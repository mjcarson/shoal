"""Side A against side B, from m23-lab.sh's A/B rounds of the scans plan's After M23 optional box

Reads the slim captures `fetch` writes under a results directory, `m23-r<round>-<which>.json`, and each
round's side, `m23-r<round>-side.txt`, and prints a table of every round's figures, then each figure's
median and range for each side, the ratio of the medians, B over A, and whether the two sides' ranges are
disjoint, which is all a difference is judged by.

    python3 -I shoal-spike-scan/results/ab-report.py rewrite <out>/m23   # O150: REWRITE_ONLY rounds
    python3 -I shoal-spike-scan/results/ab-report.py keyword <out>/m23   # O145, O152: KEYWORD_ONLY rounds
    python3 -I shoal-spike-scan/results/ab-report.py big <out>/m23       # O154, O153: BIG_ONLY rounds
    python3 -I shoal-spike-scan/results/ab-report.py pace <out>/m23...   # O155: BIG_ONLY rounds, a directory a setting
    python3 -I shoal-spike-scan/results/ab-report.py big <out>/m23 --pair A,C   # O147: a third side

Since O147's A/B a run may name three sides; `--pair X,Y` compares side Y with side X, A against B unless named.

What each reads:

- `rewrite`: the cell overwriting archived rows (`rw50/b1/none`): its inserts a second and insert and read
  p99 over the measured window, and over its whole run each Zen1 host's device reads an insert and its node's
  cpu milliseconds an insert, the inserts counted over every second the device counters span.
- `keyword`: the cell beside a full scan of `Keyword` (`rw50/b1/scan`): the scan's partitions a second and
  the cell's read p99 during it, and from every member's own figures over the arm the scan's encode steps a
  resident partition, their wall a resident partition and its steps past 100 us.
- `pace`: a scan's pace on each member's device (each Zen1 member's until O187), over the scan of Big alone and the cell beside the
  scan of Big, a directory a setting of `scans.device_reads`: the scan's partitions a second, the device's
  busy time a MiB the scans took and its reads' size, the reads that waited for a place and the takes that
  waited their turn a second with their mean waits, the pages ended short, and the cost a byte learned.
- `big`: Big's capture: the cell's inserts a second and read p99 during the scan (`rw50/b1/scan`), and over
  the scan of Big alone (`scan/Big/none`) its partitions a second, every node's cpu milliseconds a thousand
  partitions, and the Zen1 members' captures past 100 us on their own cpu a 10,000 and those its view held.
  Since O149 also the cell's insert p99 during the scan, the cell alone after the restart (`rw50/b1/none`),
  the scan of Big alone's MiB a second and the Zen1 hosts' partitions a device read over its run, and how
  long the round's restart before the capture took, from the `restart.txt` beside its samples
  (`<results>/samples/m23-r<round>-samples/`) where the round timed it.

Since X38 (2026-11-14) `big` and `keyword` also read who answered a scan's pages, each side a choice of the
driver's copies (`--scan-copies`): each member's share of the pages, the share a copy that led its group
answered and the tablets a member's streams took from another member's lane, beside the cell and, for Big,
alone; how long the whole scan beside the cell took, from its event's `done` mark; and the paced stream's
insert p99, the median second before the scan and while it ran, which for Keyword writes to the groups the
scan reads.

Since O181 (2026-11-30) `big` also reads the Zen1 members' reads of their archive maps, over the scan of Big
alone and over the cell beside it, from every member's own figures over the arm: the map's bytes a partition
the scan read and a byte of its data, its bytes a read, and the pages its walks took from the scans' cache a
page they read. And Big alone's partitions a second over its whole arm, warmup and measure, beside the Zen1
members' own over the arm: a scan of Big alone repeats, each scan a fast start and then a tail the Zen1 members
read alone, so the measured minute's rate moves with where it falls in that cycle; and every node's cpu over the
arm a 1,000 partitions the arm read, where the older figure divides it by the measured minute's partitions.

Since O187 (2026-12-03) `big` also reads, over the scan of Big alone, each member's dry seconds a minute, the seconds
of its node's own series in which it read no partition while another member read, which is that tail, and its paced
MiB a second over the seconds it read; and each member's tablets taken from another member's lane, which client
pages count since O187 as the walk does. `pace` reads every member, europa among them, not the Zen1 members alone.
"""

import json
import os
import re
import statistics
import sys

# the lab's Zen1 hosts, whose 970 EVOs and cores the figures are read on
ZEN1 = ("titan", "hyperion")


def median_range(values):
    """A list's median and range, or None for an empty list

    Arguments:
        values: the values
    """
    values = [value for value in values if value is not None]
    if not values:
        return None
    return statistics.median(values), min(values), max(values)


def disjoint(one, other):
    """Whether two ranges do not overlap

    Arguments:
        one: a (median, low, high)
        other: another
    """
    return one[2] < other[1] or other[2] < one[1]


def arm(capture, wanted):
    """An arm's first run of a capture, or None

    Arguments:
        capture: the capture
        wanted: the arm's id
    """
    for entry in capture.get("arms", []):
        if entry.get("id") == wanted and entry.get("runs"):
            return entry["runs"][0]
    return None


def event_marks(run):
    """A run's event marks by kind, the first of each

    Arguments:
        run: the run
    """
    marks = {}
    for mark in ((run.get("event") or {}).get("marks")) or []:
        marks.setdefault(mark.get("kind"), mark)
    return marks


def whole_scan_secs(run):
    """How long a run's scan event took, from its `done` mark's note, or None if it never finished

    Arguments:
        run: the run
    """
    note = (event_marks(run).get("done") or {}).get("note") or ""
    matched = re.search(r"in ([0-9.]+)s", note)
    return float(matched.group(1)) if matched else None


def copies_figures(scan, label, out):
    """Who answered a scan's pages (X38): each member's share of them, the share a copy that led its group
    answered, and the tablets a member's streams took from another member's lane

    Arguments:
        scan: a window's scan summary
        label: what the window was, for the figures' names
        out: where the figures go
    """
    members = (scan or {}).get("members") or {}
    pages = sum(member.get("pages", 0) for member in members.values())
    if not pages:
        return
    for name in sorted(members):
        out[f"{name} share of pages, {label}"] = members[name].get("pages", 0) / pages
    # each member's tablets taken from another's lane, counted on client pages since O187 as on the walk
    for name in sorted(members):
        out[f"{name} tablets taken from another lane, {label}"] = members[name].get("taken", 0)
    out[f"pages a leader's copy answered, {label}"] = sum(member.get("led", 0) for member in members.values()) / pages
    out[f"tablets taken from another lane, {label}"] = sum(member.get("taken", 0) for member in members.values())


def paced_figures(run, out):
    """The paced stream's insert p99 beside a scan event (X38): the median second of the measured seconds
    before the event was asked, and of the seconds from then until the scan was done

    Arguments:
        run: the run
        out: where the figures go
    """
    series = (run.get("paced") or {}).get("series") or []
    marks = event_marks(run)
    start = (marks.get("requested") or {}).get("at_ms")
    if start is None or not series:
        return
    end = (marks.get("done") or {}).get("at_ms", float("inf"))
    before, during = [], []
    for second in series:
        insert = ((second.get("summary") or {}).get("insert")) or {}
        if not insert.get("ok"):
            continue
        p99 = (insert.get("latency") or {}).get("p99_ms")
        at_ms = second.get("at", 0) * 1000
        if second.get("phase") == "measure" and at_ms + 1000 <= start:
            before.append(p99)
        elif start <= at_ms and at_ms + 1000 <= end:
            during.append(p99)
    if before:
        out["paced insert p99 ms, median second before"] = statistics.median(before)
    if during:
        out["paced insert p99 ms, median second during"] = statistics.median(during)


def kind_figure(window, kind, field):
    """One figure of an op kind in a window

    Arguments:
        window: the window
        kind: read or insert
        field: per_sec, p99_ms
    """
    figures = (window or {}).get(kind) or {}
    if field == "per_sec":
        return figures.get("per_sec")
    return (figures.get("latency") or figures).get(field)


def inserts_of(run):
    """Every insert a run's series counted, warmup and measure alike, which its device counters span

    Arguments:
        run: the run
    """
    return sum(((second.get("summary") or {}).get("insert") or {}).get("ok") or 0 for second in run.get("series") or [])


def host_figures(run, host):
    """A host's device reads and its node's cpu seconds over a run, or None

    Arguments:
        run: the run
        host: the host
    """
    for entry in run.get("devices") or []:
        if entry.get("host") == host:
            reads = sum(device.get("reads", 0) for device in entry.get("devices") or [])
            cpu = sum(process.get("cpu_secs", 0) for process in entry.get("processes") or [] if process.get("name") == "x16-node")
            return reads, cpu
    return None


def all_cpu(run):
    """Every host's node cpu seconds over a run

    Arguments:
        run: the run
    """
    total = 0.0
    for entry in run.get("devices") or []:
        total += sum(process.get("cpu_secs", 0) for process in entry.get("processes") or [] if process.get("name") == "x16-node")
    return total


def scan_delta(run, path):
    """What every member's scan figures moved over a run, summed, at a path into a member's figures

    Arguments:
        run: the run
        path: the keys into a member's `scans` figures, its last a number or a list
    """
    series = [sample for sample in run.get("server_series") or [] if sample.get("scans")]
    if len(series) < 2:
        return None, {}
    def at(figures):
        for key in path:
            if isinstance(figures, list):
                figures = figures[key] if key < len(figures) else 0
            else:
                figures = (figures or {}).get(key, 0)
        return figures or 0
    total, by_member = 0, {}
    last = series[-1]["scans"]
    for member, figures in last.items():
        # from the first sample that has the member, since a member's first figures can come a second late,
        # and counting it from nothing would take in every arm its node ran before (O181)
        first = next((sample["scans"][member] for sample in series if member in sample["scans"]), {})
        moved = at(figures) - at(first)
        by_member[member] = moved
        total += moved
    return total, by_member


def zen1_per_sec(run, path):
    """What the Zen1 members' figures at a path moved over a run, summed, a second of the run's series (O181)

    Arguments:
        run: the run
        path: the keys into a member's `scans` figures
    """
    series = [sample for sample in run.get("server_series") or [] if sample.get("scans")]
    if len(series) < 2:
        return None
    rate = 0.0
    for host in ZEN1:
        # from the first sample that has the member to the last
        held = [sample for sample in series if host in sample["scans"]]
        if len(held) < 2:
            return None
        first, last = held[0], held[-1]
        secs = (last["at_ms"] - first["at_ms"]) / 1000
        if secs <= 0:
            return None
        def at(figures):
            for key in path:
                figures = (figures or {}).get(key, 0)
            return figures or 0
        rate += (at(last["scans"][host]) - at(first["scans"][host])) / secs
    return rate


def dry_figures(run, label, out):
    """Each member's seconds a minute it read nothing while another read, and its paced MiB a second while it read,
    over a run's every-second series of its node's own figures (O187)

    A whole scan of Big ends at the pace of the members that hold its last tablets, so a member that has read
    everything it can take stands idle until they finish: its dry seconds. While it reads, its pace is what its
    device's share and byte ceiling allow it.

    Arguments:
        run: the run
        label: what the run was, for the figures' names
        out: where the figures go
    """
    series = [sample for sample in run.get("server_series") or [] if sample.get("scans")]
    if len(series) < 2:
        return
    members = sorted({member for sample in series for member in sample["scans"]})
    span = (series[-1]["at_ms"] - series[0]["at_ms"]) / 1000
    if span <= 0:
        return
    dry = {member: 0.0 for member in members}
    reading = {member: [0.0, 0] for member in members}
    for before, after in zip(series, series[1:]):
        secs = (after["at_ms"] - before["at_ms"]) / 1000
        if secs <= 0:
            continue
        moved = {member: _at(after["scans"].get(member), ("scan", "partitions"))
                 - _at(before["scans"].get(member), ("scan", "partitions")) for member in members}
        for member in members:
            if moved[member] <= 0 and any(moved[other] > 0 for other in members if other != member):
                dry[member] += secs
            elif moved[member] > 0:
                paced = sum(_at(after["scans"].get(member), (key,)) - _at(before["scans"].get(member), (key,))
                            for key in ("idle_bytes", "trickled_bytes"))
                reading[member][0] += secs
                reading[member][1] += paced
    for member in members:
        out[f"{member} dry s a minute, {label}"] = dry[member] * 60 / span
        secs, paced = reading[member]
        if secs:
            out[f"{member} paced MiB/s while reading, {label}"] = paced / secs / (1 << 20)


def map_figures(run, label, out):
    """The Zen1 members' reads of their archive maps over a run, beside the data their scan read (O181)

    Arguments:
        run: the run
        label: what the run was, which names its figures
        out: the figures, added to
    """
    # each Zen1 member's figures moved over the run, summed over the two
    def zen1(path):
        _, by_member = scan_delta(run, path)
        return sum(by_member.get(host, 0) for host in ZEN1)
    reads = zen1(("scan", "map_reads"))
    taken = zen1(("scan", "map_bytes"))
    cached = zen1(("scan", "map_cached"))
    partitions = zen1(("scan", "partitions"))
    data = zen1(("scan", "bytes"))
    if partitions:
        out[f"Zen1 map bytes a partition, {label}"] = taken / partitions
    if data:
        out[f"Zen1 map bytes a data byte, {label}"] = taken / data
    if reads:
        out[f"Zen1 map bytes a read, {label}"] = taken / reads
    if taken:
        out[f"Zen1 map pages cached a page read, {label}"] = cached * 4096 / taken


def rounds(root, which):
    """Every round of a kind under a results directory, its side and its capture, in round order

    Arguments:
        root: the directory
        which: the capture's name past its round, `rewrite`, `keyword` or `big`
    """
    found = []
    for name in os.listdir(root):
        matched = re.fullmatch(rf"m23-r(\d+)-{which}\.json", name)
        if not matched:
            continue
        round_ = int(matched.group(1))
        side_path = os.path.join(root, f"m23-r{round_}-side.txt")
        side = "?"
        if os.path.exists(side_path):
            with open(side_path, encoding="utf-8") as handle:
                side = handle.read().split()[1].rstrip(":")
        with open(os.path.join(root, name), encoding="utf-8") as handle:
            found.append((round_, side, json.load(handle)))
    return sorted(found)


def rewrite_figures(capture):
    """A rewrite round's figures

    Arguments:
        capture: its rewrite capture
    """
    run = arm(capture, "rw50/b1/none")
    if run is None:
        return {}
    measured = run.get("measured") or {}
    out = {
        "inserts/s": kind_figure(measured, "insert", "per_sec"),
        "insert p99 ms": kind_figure(measured, "insert", "p99_ms"),
        "read p99 ms": kind_figure(measured, "read", "p99_ms"),
    }
    inserts = inserts_of(run)
    for host in ZEN1:
        figures = host_figures(run, host)
        if figures and inserts:
            out[f"{host} device reads an insert"] = figures[0] / inserts
            out[f"{host} node cpu ms an insert"] = figures[1] * 1000 / inserts
    return out


def keyword_figures(capture):
    """A Keyword round's figures

    Arguments:
        capture: its Keyword capture
    """
    run = arm(capture, "rw50/b1/scan")
    if run is None:
        return {}
    during = (((run.get("event") or {}).get("windows") or {}).get("during")) or {}
    out = {
        "scan partitions/s": (during.get("scan") or {}).get("partitions_per_sec"),
        "cell read p99 ms": kind_figure(during, "read", "p99_ms"),
        "cell inserts/s": kind_figure(during, "insert", "per_sec"),
        "cell insert p99 ms": kind_figure(during, "insert", "p99_ms"),
        "whole scan beside the cell s": whole_scan_secs(run),
    }
    # who answered its pages, and the paced stream writing into the groups it reads (X38)
    copies_figures(during.get("scan"), "beside the cell", out)
    paced_figures(run, out)
    resident, _ = scan_delta(run, ("scan", "resident"))
    steps, _ = scan_delta(run, ("scan", "encodes", "all", "steps"))
    wall, _ = scan_delta(run, ("scan", "encodes", "all", "wall_ns"))
    past, _ = scan_delta(run, ("scan", "steps_past", 0))
    if resident:
        out["encode steps a resident partition"] = steps / resident
        out["encode wall us a resident partition"] = wall / resident / 1000
    out["scan steps past 100 us"] = past
    partitions = (during.get("scan") or {}).get("partitions")
    if partitions:
        out["node cpu ms a 1,000 partitions"] = all_cpu(run) * 1e6 / partitions
    return out


def big_figures(capture):
    """A Big round's figures

    Arguments:
        capture: its Big capture
    """
    out = {}
    beside = arm(capture, "rw50/b1/scan")
    if beside is not None:
        during = (((beside.get("event") or {}).get("windows") or {}).get("during")) or {}
        out["cell inserts/s"] = kind_figure(during, "insert", "per_sec")
        out["cell read p99 ms"] = kind_figure(during, "read", "p99_ms")
        out["cell insert p99 ms"] = kind_figure(during, "insert", "p99_ms")
        # how long the whole scan took beside the cell, who answered its pages, and the paced stream (X38)
        out["whole scan beside the cell s"] = whole_scan_secs(beside)
        copies_figures(during.get("scan"), "beside the cell", out)
        paced_figures(beside, out)
        map_figures(beside, "beside the cell", out)
        # each member's idle seconds while another read the scan, and its pace while it read (O187)
        dry_figures(beside, "beside the cell", out)
    # the cell alone after the restart, every row of Big on disk beside it (O149)
    cell = arm(capture, "rw50/b1/none")
    if cell is not None:
        measured = cell.get("measured") or {}
        out["cell alone inserts/s"] = kind_figure(measured, "insert", "per_sec")
        out["cell alone read p99 ms"] = kind_figure(measured, "read", "p99_ms")
        out["cell alone insert p99 ms"] = kind_figure(measured, "insert", "p99_ms")
    alone = arm(capture, "scan/Big/none")
    if alone is not None:
        measured = alone.get("measured") or {}
        scan = measured.get("scan") or {}
        out["Big alone partitions/s"] = scan.get("partitions_per_sec")
        out["Big alone MiB/s"] = (scan.get("bytes_per_sec") or 0) / (1 << 20) or None
        # its pages a million partitions, which a stream's batch smaller than its pages read would raise (O187)
        if scan.get("partitions"):
            out["Big alone pages a million partitions"] = (scan.get("pages") or 0) * 1e6 / scan["partitions"]
        copies_figures(scan, "Big alone", out)
        map_figures(alone, "Big alone", out)
        # each member's idle seconds while another read, and its pace while it read (O187)
        dry_figures(alone, "Big alone", out)
        # over its whole arm, warmup and measure, about four whole scans of Big: the measured minute holds one scan
        # and part of the next, so where it falls in a scan's cycle, its fast start or its Zen1-bound tail, moves the
        # minute's rate more than a few percent (O181)
        warm_scan = (alone.get("warmup") or {}).get("scan") or {}
        whole = [(part.get("partitions") or 0, part.get("partitions_per_sec") or 0) for part in (warm_scan, scan)]
        if all(rate for _, rate in whole):
            out["Big alone partitions/s over its arm"] = (
                sum(count for count, _ in whole) / sum(count / rate for count, rate in whole))
        # and the Zen1 members' own partitions a second over the arm, which read throughout it, their devices' share
        # binding each scan's tail (O181)
        zen1_rate = zen1_per_sec(alone, ("scan", "partitions"))
        if zen1_rate:
            out["Zen1 partitions/s, Big alone"] = zen1_rate
        # every node's cpu over the arm a 1,000 partitions the arm read, both over the same seconds: the figure above
        # takes the arm's cpu over the measured minute's partitions alone (O181)
        arm_partitions = sum(count for count, _ in whole)
        if arm_partitions:
            out["node cpu ms a 1,000 partitions over its arm, Big alone"] = all_cpu(alone) * 1e6 / arm_partitions
        # the Zen1 members' partitions, warmup and measure, over their hosts' device reads, which the
        # counters span the same way (M23's exit's figure, m23-report.py's `scan_alone`)
        warm = (alone.get("warmup") or {}).get("scan") or {}
        read = sum(((scan.get("members") or {}).get(host) or {}).get("partitions", 0)
                   + ((warm.get("members") or {}).get(host) or {}).get("partitions", 0) for host in ZEN1)
        reads = sum((host_figures(alone, host) or (0, 0))[0] for host in ZEN1)
        if read and reads:
            out["Zen1 partitions a device read, Big alone"] = read / reads
        if scan.get("partitions"):
            out["node cpu ms a 1,000 partitions, Big alone"] = all_cpu(alone) * 1e6 / scan["partitions"]
        # the Zen1 members' captures past 100 us on their own cpu a 10,000, and those its view held
        captures, by_member = scan_delta(alone, ("scan", "capture_parts", "all", "captures"))
        long_, long_by = scan_delta(alone, ("scan", "capture_parts", "long", "captures"))
        view, view_by = scan_delta(alone, ("scan", "capture_parts", "held_by", 2))
        zen_captures = sum(by_member.get(host, 0) for host in ZEN1)
        if zen_captures:
            out["Zen1 long captures a 10,000"] = sum(long_by.get(host, 0) for host in ZEN1) * 10_000 / zen_captures
            out["Zen1 view-held captures a 10,000"] = sum(view_by.get(host, 0) for host in ZEN1) * 10_000 / zen_captures
    # Keyword scanned alone, sorted, its partitions a second over the measured minute and its whole arm, its pages a
    # million partitions, every node's cpu a 1,000 partitions and the Zen1 members' partitions a device read: what
    # O203 counts from its index slots where O185 counted Big's from its entries
    keyword = arm(capture, "scan/Keyword/none")
    if keyword is not None:
        scan = (keyword.get("measured") or {}).get("scan") or {}
        warm = (keyword.get("warmup") or {}).get("scan") or {}
        out["Keyword alone partitions/s"] = scan.get("partitions_per_sec")
        whole = [(part.get("partitions") or 0, part.get("partitions_per_sec") or 0) for part in (warm, scan)]
        if all(rate for _, rate in whole):
            out["Keyword alone partitions/s over its arm"] = (
                sum(count for count, _ in whole) / sum(count / rate for count, rate in whole))
        if scan.get("partitions"):
            out["Keyword alone pages a million partitions"] = (scan.get("pages") or 0) * 1e6 / scan["partitions"]
            out["node cpu ms a 1,000 partitions, Keyword alone"] = all_cpu(keyword) * 1e6 / scan["partitions"]
        read = sum(((scan.get("members") or {}).get(host) or {}).get("partitions", 0)
                   + ((warm.get("members") or {}).get(host) or {}).get("partitions", 0) for host in ZEN1)
        reads = sum((host_figures(keyword, host) or (0, 0))[0] for host in ZEN1)
        if read and reads:
            out["Zen1 partitions a device read, Keyword alone"] = read / reads
    # the scan steps past 100 us by the wall alone, a step's thread off its cpu inside it, which is O147's figure
    # (F130): over the scan of Big alone and over the cell beside it, the Zen1 members' a 10,000 steps and every
    # member's together
    for label, arm_id in (("Big alone", "scan/Big/none"), ("cell beside Big", "rw50/b1/scan")):
        run = arm(capture, arm_id)
        if run is None:
            continue
        alone, steps = wall_alone(run)
        zen_steps = sum(steps.get(host, 0) for host in ZEN1)
        if zen_steps:
            out[f"Zen1 steps past 100 us by the wall alone a 10,000, {label}"] = (
                sum(alone.get(host, 0) for host in ZEN1) * 10_000 / zen_steps)
        if steps:
            out[f"steps past 100 us by the wall alone, {label}"] = sum(alone.values())
    return out


def wall_alone(run):
    """Every member's scan steps past 100 us by the wall alone over a run, and every step it took, by member

    A step's clock reads its own cpu inside its wall, so a step past the bound by the wall but not on its own cpu
    was off its cpu inside it (F130, item 353), the steps O147's io_uring workers were named for.

    Arguments:
        run: the run
    """
    alone, steps = {}, {}
    for kind in ("captures", "encodes"):
        _, past = scan_delta(run, ("scan", kind, "past", 0))
        _, own = scan_delta(run, ("scan", kind, "past_cpu", 0))
        _, taken = scan_delta(run, ("scan", kind, "all", "steps"))
        for member, value in past.items():
            alone[member] = alone.get(member, 0) + value - own.get(member, 0)
        for member, value in taken.items():
            steps[member] = steps.get(member, 0) + value
    return alone, steps


def pace_rows(label, capture):
    """A Big round's pace figures, an arm and a member a row

    Arguments:
        label: the round's setting and number
        capture: its Big capture
    """
    rows = []
    for arm_id in ("scan/Big/none", "rw50/b1/scan"):
        run = arm(capture, arm_id)
        if run is None:
            continue
        series = [sample for sample in run.get("server_series") or [] if sample.get("scans")]
        if len(series) < 2:
            continue
        secs = max((series[-1]["at_ms"] - series[0]["at_ms"]) / 1000, 1e-9)
        window = (run.get("measured") or {}) if arm_id.startswith("scan/") else ((((run.get("event") or {}).get("windows") or {}).get("during")) or {})
        partitions = (window.get("scan") or {}).get("partitions_per_sec")
        # every member, europa among them since O187, whose takes wait on its byte ceiling while it reads
        for host in sorted({member for sample in series for member in sample["scans"]}):
            first, last = series[0]["scans"].get(host) or {}, series[-1]["scans"].get(host) or {}
            moved = lambda *path: _at(last, path) - _at(first, path)
            byte_count = moved("idle_bytes") + moved("trickled_bytes")
            reads = moved("scan", "reads")
            pages = moved("scan", "pages")
            read_waits, take_waits = moved("read_waits"), moved("take_waits")
            rows.append({
                "round": label, "arm": arm_id, "member": host,
                "partitions/s": partitions,
                # the scans' busy time on its devices a second over the arm, against their share of 75 ms (O208)
                "busy ms a second": moved("busy_us") / 1000 / secs,
                "busy ms a MiB": moved("busy_us") / 1000 / (byte_count / (1 << 20)) if byte_count else None,
                "KiB a read": byte_count / 1024 / reads if reads else None,
                "reads/s": reads / secs,
                "read waits/s": read_waits / secs,
                "mean read wait ms": moved("read_wait_us") / 1000 / read_waits if read_waits else None,
                "take waits/s": take_waits / secs,
                "mean take wait ms": moved("take_wait_us") / 1000 / take_waits if take_waits else None,
                "pages ended short": moved("scan", "ended_short") / pages if pages else None,
                "cost ps a byte": _at(last, ("cost_ps",)) or None,
            })
    return rows


def _at(figures, path):
    """A number at a path into a member's figures, zero where it is not

    Arguments:
        figures: the member's figures
        path: the keys
    """
    for key in path:
        figures = (figures or {}).get(key, 0)
    return figures or 0


def pace(dirs):
    """Print each setting's Big rounds' pace, an arm and a member a row

    Arguments:
        dirs: the results directories, a setting each
    """
    rows = []
    for root in dirs:
        setting = os.path.basename(os.path.dirname(os.path.normpath(root))) or root
        for round_, side, capture in rounds(root, "big"):
            # an A/B round names its side, so a side's rows are read together (O208)
            label = f"{setting} r{round_}" if side == "?" else f"{setting} r{round_} {side}"
            rows.extend(pace_rows(label, capture))
    if not rows:
        sys.exit(f"no big rounds under {dirs}")
    names = [name for name in rows[0] if name not in ("round", "arm", "member")]
    print("| Round | Arm | Member | " + " | ".join(names) + " |")
    print("| --- | --- | --- | " + " | ".join("---" for _ in names) + " |")
    fmt = lambda value: "-" if value is None else f"{value:.4g}"
    for row in rows:
        print(f"| {row['round']} | {row['arm']} | {row['member']} | " + " | ".join(fmt(row[name]) for name in names) + " |")


def restart_figures(root, round_):
    """How long a round's restart before its capture took, in seconds, where the round timed it

    Arguments:
        root: the results directory of the round's captures, `<results>/m23`
        round_: the round
    """
    path = os.path.join(os.path.dirname(os.path.normpath(root)), "samples", f"m23-r{round_}-samples", "restart.txt")
    if not os.path.exists(path):
        return {}
    marks = {}
    with open(path, encoding="utf-8") as handle:
        for line in handle:
            fields = line.split()
            if len(fields) == 2:
                marks[fields[0]] = float(fields[1])
    out = {}
    if "asked" in marks and "returned" in marks:
        out["restart returned s"] = marks["returned"] - marks["asked"]
    if "asked" in marks and "up" in marks:
        out["restart to every member up s"] = marks["up"] - marks["asked"]
    return out


def main(kind, root, first="A", second="B"):
    """Print the rounds and the sides

    Arguments:
        kind: rewrite, keyword or big
        root: the results directory
        first: the side the other is compared with
        second: the side compared with it
    """
    read = {"rewrite": rewrite_figures, "keyword": keyword_figures, "big": big_figures}[kind]
    found = [(round_, side, read(capture)) for round_, side, capture in rounds(root, kind)]
    # a Big round's restart before its capture, where the round timed it (O149)
    if kind == "big":
        for round_, _, figures in found:
            figures.update(restart_figures(root, round_))
    if not found:
        sys.exit(f"no {kind} rounds under {root}")
    names = []
    for _, _, figures in found:
        for name in figures:
            if name not in names:
                names.append(name)
    print(f"### Every {kind} round\n")
    print("| Round | Side | " + " | ".join(names) + " |")
    print("| --- | --- | " + " | ".join("---" for _ in names) + " |")
    fmt = lambda value: "-" if value is None else f"{value:.4g}"
    for round_, side, figures in found:
        print(f"| {round_} | {side} | " + " | ".join(fmt(figures.get(name)) for name in names) + " |")
    print(f"\n### Side {first} against side {second}\n")
    print(f"| Figure | {first}, median [range] | {second}, median [range] | {second}/{first} | Disjoint |")
    print("| --- | --- | --- | --- | --- |")
    for name in names:
        sides = {side: median_range([figures.get(name) for _, s, figures in found if s == side]) for side in (first, second)}
        one, other = sides[first], sides[second]
        if one is None or other is None:
            continue
        ratio = other[0] / one[0] if one[0] else None
        apart = "yes" if disjoint(one, other) else "no"
        print(f"| {name} | {one[0]:.4g} [{one[1]:.4g}, {one[2]:.4g}] | {other[0]:.4g} [{other[1]:.4g}, {other[2]:.4g}] | "
              f"{'-' if ratio is None else f'{ratio:.3f}'} | {apart} |")


if __name__ == "__main__":
    args = sys.argv[1:]
    # the pair of sides compared, A against B unless named
    pair = ("A", "B")
    if "--pair" in args:
        at = args.index("--pair")
        pair = tuple(args[at + 1].split(","))
        del args[at:at + 2]
    if len(args) >= 2 and args[0] == "pace":
        pace(args[1:])
    elif len(args) == 2 and args[0] in ("rewrite", "keyword", "big"):
        main(args[0], args[1], *pair)
    else:
        sys.exit("ab-report.py rewrite|keyword|big <results>/m23 [--pair X,Y] | pace <results>/m23...")
