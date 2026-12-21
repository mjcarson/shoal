#!/usr/bin/env python3
"""M27's exit's report, its side cluster's half: the rounds of m27-exit-lab.sh read beside its predictions.

    python3 -I shoal-spike-scan/results/m27-exit-report.py <captures> [--streams N] [--seqs N]
    python3 -I shoal-spike-scan/results/m27-exit-report.py <captures> --again --before <first run's captures>

`--again` judges the run again on the exit's fixes (`m27-exit-again/predictions.md`, 8 to 14 and 16) in place of the
first run's predictions, and `--before` prints the first run's figures beside each of this run's.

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

Since the exit's fixes (its run again, 2026-11-27) it reads too:

- each member's scan busy time over an ordered read's first 120 s and the 180 s after them, from its own figures a
  second, against the share (item 449's fix: no device past its share in a read's first minutes);
- the pages each member answered and how many a leader's copy did, which the bench records by tablet since item 451;
- each capture's scan steps by kind, the index's among them since item 450, past 100 us by the wall and by their own
  cpu, counted over the capture alone, since the rows capture follows the entries capture with no restart.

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
    in nanoseconds, its scan busy milliseconds a second, its takes' waits in seconds, and since item 488 the reads its
    devices took for wakes a second and those of them that taught, None from a build before"""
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
            # the reads taken for wakes (item 467), counted in a node's figures since item 488, and those of them
            # whose wake answered awake and so taught
            "wakes": (end["wake_reads"] - start.get("wake_reads", 0)) / secs if "wake_reads" in end else None,
            "taught": (end["wake_reads_taught"] - start.get("wake_reads_taught", 0)) / secs
            if "wake_reads_taught" in end else None,
        }
    return out


# the first run's whole rows a second alone after a restart, its median over four rounds (m27-exit/side-report.md)
FIRST_FRESH_ROWS = 1315.2
# an ordered read's first minutes, where the first run's devices were busy past their share: its first 120 s, then the
# 180 s after them
BUSY_WINDOWS = ((0, 120), (120, 300))


def busy_windows(run):
    """Each member's scan busy milliseconds a second over each of BUSY_WINDOWS, counted from an ordered read's request,
    or from the run's first sample for a run with no event, or {} where the run keeps no figures a second

    # Arguments

    * `run` - The run whose members' figures a second are read
    """
    series = [sample for sample in (run.get("server_series") or []) if "scans" in sample]
    if len(series) < 2:
        return {}
    # where the read began: its request, or the run's start for the ordered kind alone
    marks = (run.get("event") or {}).get("marks") or []
    asked = next((mark.get("at_ms") for mark in marks if mark.get("kind") == "requested"), None)
    if asked is None:
        asked = series[0].get("at_ms", 0)
    out = {}
    for start, end in BUSY_WINDOWS:
        lo, hi = asked + start * 1000, asked + end * 1000
        # the samples at the window's edges: the last at or before its start, or the first after it where the run's
        # figures begin later (after its warmup), and the last at or before its end
        first = next((s for s in reversed(series) if s.get("at_ms", 0) <= lo), None) \
            or next((s for s in series if lo < s.get("at_ms", 0) < hi), None)
        last = next((s for s in reversed(series) if s.get("at_ms", 0) <= hi), None)
        if first is None or last is None or last is first:
            continue
        secs = (last["at_ms"] - first["at_ms"]) / 1000.0
        # a window the run ended inside is read over the seconds it covered, and one under 10 s is not read
        if secs < 10:
            continue
        for member in MEMBERS:
            a, b = first["scans"].get(member), last["scans"].get(member)
            if not a or not b:
                continue
            out[(member, start, end)] = (b.get("busy_us", 0) - a.get("busy_us", 0)) / 1000.0 / secs
    return out


def step_kinds(capture):
    """A capture's scan steps by kind, every member's summed, over the capture alone: the last sample's counts less the
    first's, each kind's (steps, past 100 us by the wall, past 100 us on its own cpu), or None before F130

    # Arguments

    * `capture` - The capture
    """
    samples = [sample for entry in capture.get("arms", []) for run in entry.get("runs", [])
               for sample in run.get("server_series") or [] if sample.get("scans")]
    if len(samples) < 2:
        return None
    first, last = samples[0]["scans"], samples[-1]["scans"]
    kinds = {}
    for member, figures in last.items():
        scan = (figures or {}).get("scan") or {}
        then = ((first.get(member) or {}).get("scan")) or {}
        for kind in ("captures", "encodes", "indexes"):
            now, before = M23.kind_counts(scan, kind), M23.kind_counts(then, kind)
            if now is None:
                continue
            before = before or (0,) * len(now)
            # the steps, then those past 100 us by the wall and on their own cpu (KIND_FIGURES' tuple, F130)
            moved = (now[0] - before[0], now[12] - before[12], now[13] - before[13])
            kinds[kind] = tuple(a + b for a, b in zip(kinds.get(kind, (0, 0, 0)), moved))
    return kinds or None


def put_members(rows, key, round_, run):
    """The pages each member answered over a run and those a leader's copy answered, under a section of its own

    # Arguments

    * `rows` - The figures, by section and name
    * `key` - The section
    * `round_` - The round
    * `run` - The run whose scan summary is read
    """
    members = (run["measured"].get("scan") or {}).get("members") or {}
    total = sum(m.get("pages", 0) for m in members.values())
    for member, figures in members.items():
        M23.put(rows, key, f"{member}: pages answered", round_, figures.get("pages"))
        if total:
            M23.put(rows, key, f"{member}: share of the pages", round_, figures.get("pages", 0) / total)
        M23.put(rows, key, f"{member}: pages a leader's copy answered", round_, figures.get("led"))


def put_busy(rows, key, round_, run):
    """Each member's scan busy time in an ordered read's first minutes, under a section of its own

    # Arguments

    * `rows` - The figures, by section and name
    * `key` - The section
    * `round_` - The round
    * `run` - The run its members' figures a second are read from
    """
    for (member, start, end), busy in busy_windows(run).items():
        M23.put(rows, key, f"{member}: device scan busy {start} to {end} s, ms a second (share {SHARE_MS:.0f})", round_, busy)


def put_steps(rows, key, round_, capture):
    """A capture's scan steps by kind past 100 us, by the wall and on their own cpu

    # Arguments

    * `rows` - The figures, by section and name
    * `key` - The section
    * `round_` - The round
    * `capture` - The capture
    """
    for kind, (steps, past, past_cpu) in (step_kinds(capture) or {}).items():
        M23.put(rows, key, f"{kind} steps in the capture", round_, steps)
        M23.put(rows, key, f"{kind} steps past 100 us by the wall", round_, past)
        M23.put(rows, key, f"{kind} steps past 100 us on their own cpu", round_, past_cpu)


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
            put_busy(rows, f"scan pace beside the cell's ordered read of {which}", round_, run)
            put_members(rows, f"who answered the cell's ordered read of {which}", round_, run)
            put_steps(rows, key, round_, capture)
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
                put_busy(rows, f"scan pace, ordered scans of {body} alone{after}", round_, run)
                put_members(rows, f"who answered ordered scans of {body} alone{after}", round_, run)
            put_steps(rows, f"ordered scans alone{' after a restart' if which == 'fresh' else ''}", round_, capture)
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
        # a build before item 488 counts no wake in its figures, and leaves these out
        if pace["wakes"] is not None:
            M23.put(rows, key, f"{member}: reads taken for wakes, a second", round_, pace["wakes"])
        if pace["taught"] is not None:
            M23.put(rows, key, f"{member}: of them taught, a second", round_, pace["taught"])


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


def judge_again(rows):
    """The run again's side cluster predictions (`m27-exit-again/predictions.md`) against the rounds' medians, a line
    each

    # Arguments

    * `rows` - The figures, by section and name
    """
    def med(key, name):
        values = rows.get((key, name))
        return statistics.median(values.values()) if values else None

    def every(key, name):
        values = rows.get((key, name))
        return bool(values) and all(value == 1 for value in values.values())

    beside = "cell beside an ordered read of every stream's {}"
    out = []
    # 8 and 9: W7 beside entries, and the read p99's ratio inside its range
    key = beside.format("entries")
    read = (med(key, "read p99 ms before"), med(key, "read p99 ms during"))
    ratio = med(key, "read p99 during / before")
    out.append((f"8. W7's read clause beside an ordered read of entries, the ratio 0.95 to 1.05 ({read[1]} against "
                f"{read[0]}, {ratio})",
                None not in read and M23.budget(*read) and ratio is not None and 0.95 <= ratio <= 1.05))
    insert = (med(key, "insert p99 ms before"), med(key, "insert p99 ms during"))
    out.append((f"9. W7's insert clause beside it ({insert[1]} against {insert[0]})", None not in insert and M23.budget(*insert)))
    # 10: both clauses beside whole rows
    key = beside.format("rows")
    read = (med(key, "read p99 ms before"), med(key, "read p99 ms during"))
    insert = (med(key, "insert p99 ms before"), med(key, "insert p99 ms during"))
    out.append((f"10. both W7 clauses beside whole rows (reads {read[1]} against {read[0]}, inserts {insert[1]} against "
                f"{insert[0]})",
                None not in read and None not in insert and M23.budget(*read) and M23.budget(*insert)))
    evictions = [med(beside.format(r), "Resident evictions in the capture") for r in READS]
    out.append(("11. no Resident eviction pass in a capture with an ordered read",
                all(value == 0 for value in evictions if value is not None)))
    rate = med(key, "rows a second during")
    out.append((f"12. every stream's every sequence once beside entries; rows 700 to 3,500 a second beside the cell "
                f"({rate}), cut at 1,200 s",
                every(beside.format("entries"), "every stream's every sequence once (1 yes)")
                and rate is not None and 700 <= rate <= 3_500))
    # 13: alone as fast as after a restart, each in its range
    alone = (med("ordered scans of entries alone", "entries a second"), med("ordered scans of rows alone", "rows a second"))
    fresh = (med("ordered scans of entries alone after a restart", "entries a second"),
             med("ordered scans of rows alone after a restart", "rows a second"))
    ratios = [a / f if a is not None and f else None for a, f in zip(alone, fresh)]
    out.append((f"13. alone within 0.80 to 1.25 of after a restart (entries {alone[0]} and {fresh[0]}, rows {alone[1]} "
                f"and {fresh[1]}); entries 30,000 to 150,000, rows 2,000 to 10,000 a second",
                all(r is not None and 0.80 <= r <= 1.25 for r in ratios)
                and all(v is not None and 30_000 <= v <= 150_000 for v in (alone[0], fresh[0]))
                and all(v is not None and 2_000 <= v <= 10_000 for v in (alone[1], fresh[1]))))
    out.append((f"criterion 5. whole rows alone after a restart past the first run's 1,315.2 a second ({fresh[1]})",
                fresh[1] is not None and fresh[1] > FIRST_FRESH_ROWS))
    # 14: no step past 100 us on its own cpu, of any kind, in a capture with an ordered read
    cpu = []
    for r in READS:
        for kind in ("captures", "encodes", "indexes"):
            value = med(beside.format(r), f"{kind} steps past 100 us on their own cpu")
            if value is not None:
                cpu.append((r, kind, value))
    out.append((f"14. no scan step past 100 us on its own cpu beside an ordered read ({cpu})",
                bool(cpu) and all(value == 0 for _, _, value in cpu)))
    # 16: no member's scans past 80 ms a second in either of a read's first windows beside the cell
    busy = []
    for r in READS:
        for (k, name), values in rows.items():
            if k == f"scan pace beside the cell's ordered read of {r}" and " device scan busy " in name:
                busy.append((r, name.split(":")[0], name.split(" busy ")[1].split(",")[0], statistics.median(values.values())))
    out.append((f"16. no member's scans busy past 80 ms a second in a read's first 120 s or the 180 s after ({busy})",
                bool(busy) and all(value <= 80 for *_, value in busy)))
    return out


def main():
    """Every section's figures, beside the first run's where asked, then the side cluster's predictions judged"""
    args = sys.argv[1:]
    root = args[0]
    streams = int(args[args.index("--streams") + 1]) if "--streams" in args else 64
    seqs = int(args[args.index("--seqs") + 1]) if "--seqs" in args else 65536
    again = "--again" in args
    rounds = load(root)
    rows = round_figures(rounds, streams * seqs)
    # the first run's figures, read the same way, where asked
    before = round_figures(load(args[args.index("--before") + 1]), streams * seqs) if "--before" in args else None
    title = "M27's exit again" if again else "M27's exit"
    print(f"# {title}, its side cluster: {len({r for r, _ in rounds})} rounds, {streams} streams of {seqs} sequences")
    for key in sorted({key for (key, _) in rows}):
        print(f"\n### {key}\n")
        if before is None:
            print("| Figure | Rounds |")
            print("| --- | --- |")
        else:
            print("| Figure | Rounds | The first run |")
            print("| --- | --- | --- |")
        for (k, name), values in sorted(rows.items()):
            if k != key:
                continue
            if before is None:
                print(f"| {name} | {M23.cell(values)} |")
            else:
                first = before.get((k, name))
                print(f"| {name} | {M23.cell(values)} | {M23.cell(first) if first else 'none'} |")
    print("\n### The predictions\n")
    print("| Prediction | Held |")
    print("| --- | --- |")
    for line, held in (judge_again(rows) if again else judge(rows)):
        print(f"| {line} | {'yes' if held else 'no'} |")


if __name__ == "__main__":
    main()
