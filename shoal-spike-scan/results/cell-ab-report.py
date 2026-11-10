"""The cell alone, side A against side B, from m23-lab.sh's CELL_ONLY captures

Reads every `cell-r<round>-<side>-cell.json` slim capture under a results directory and the
`cell-r<round>-<side>-mem/` beside it (its side, its nodes' environment and resident sets), and
prints each figure's median and range for each side, the ratio of the medians, B over A, and
whether the ranges are disjoint, which is all a difference is judged by.

An arm beside no event is named by its workload, as before; one beside an event by its workload and
the event (`rw50/kill`), with the event's windows and, for a node killed or stopped and started
again, how long its groups took to catch up from its restart and from its kill. Since O149 a
side-round's restart capture (`cell-r<round>-<side>-restart.json`, CELL_RESTART=1) is read as
`restart rw50`, its measured window holding hyperion's restart under the cell, beside the restart's
own times (`restart.txt`): from `reconfigure` restarting the unit to every member seeing it up and
to the node itself caught up. Every member's evictions by what began them and its floor checks are
summed over each arm from the capture's own seconds, and each node's WAL segments and those handed
to its compactors read from the members' figures (`stats.json`) over the whole side-round.

    python3 -I shoal-spike-scan/results/cell-ab-report.py shoal-spike-scan/results/found-<item>/cell
    python3 -I shoal-spike-scan/results/cell-ab-report.py <out>/cell --pair A,C   # a third side (O147)

Since O147's A/B a run may name three sides; `--pair X,Y` compares side Y with side X, A against B unless named.
"""

import datetime
import gzip
import json
import os
import re
import statistics
import sys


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


def latency(measured, kind, field):
    """One latency figure of an op kind in an arm's measured window

    Arguments:
        measured: the window
        kind: read or insert
        field: p50_ms, p99_ms, p999_ms or per_sec
    """
    figures = (measured or {}).get(kind) or {}
    if field == "per_sec":
        return figures.get("per_sec")
    return (figures.get("latency") or {}).get(field)


def resident(mem_dir):
    """Each host's resident set and huge pages, in MiB, by when it was read

    Arguments:
        mem_dir: the side-round's memory directory
    """
    sets = {}
    path = os.path.join(mem_dir, "rss.txt")
    if not os.path.exists(path):
        return sets
    for line in open(path):
        fields = line.split()
        if len(fields) < 3:
            continue
        when, host = fields[0], fields[1]
        values = dict(re.findall(r"(\w+):(\d+)", " ".join(fields[2:])))
        sets[(when, host)] = {key: int(value) / 1024 for key, value in values.items()}
    return sets


def peak_resident(capture):
    """Each member's largest resident set over every arm's seconds, in MiB

    Arguments:
        capture: the slim capture
    """
    peaks = {}
    for arm in capture.get("arms", []):
        for run in arm.get("runs", []):
            for second in run.get("server_series") or []:
                for host, memory in (second.get("memory") or {}).items():
                    value = (memory or {}).get("resident_bytes")
                    if value:
                        peaks[host] = max(peaks.get(host, 0), value / (1 << 20))
    return peaks


def counted(capture, field):
    """Each member's count of a memory figure over each arm, summed over the arm's seconds

    The figure is a member's count since its process started, so a member killed and started again
    in an arm counts from zero once it is back: every rise between two seconds is summed, and a
    second below the one before it counts as a rise from zero.

    Arguments:
        capture: the slim capture
        field: the member's memory figure, as `evicted_by_budget`
    """
    totals = {}
    for arm in capture.get("arms", []):
        name = arm_name(arm)
        for run in arm.get("runs", []):
            last = {}
            for second in run.get("server_series") or []:
                for host, memory in (second.get("memory") or {}).items():
                    value = (memory or {}).get(field) or 0
                    before = last.get(host)
                    if before is not None:
                        rise = value - before if value >= before else value
                        totals[(name, host)] = totals.get((name, host), 0) + rise
                    else:
                        totals.setdefault((name, host), 0)
                    last[host] = value
    return totals


def arm_name(arm):
    """An arm's name in the report: its workload beside no event, its workload and event beside one

    Arguments:
        arm: the arm
    """
    workload = arm.get("workload") or arm["id"].split("/")[0]
    parts = arm.get("id", "").split("/")
    event = parts[2] if len(parts) > 2 else "none"
    return workload if event == "none" else "%s/%s" % (workload, event)


def event_figures(run):
    """A run's event's figures: its windows' p99s and rates, and a returning node's catch up

    The catch up is read from the bench's own marks: from the node's restart, and from its kill or
    stop, to when its groups caught up. None of each where the event had none.

    Arguments:
        run: the run
    """
    event = run.get("event") or {}
    out = {}
    for window, figures in (event.get("windows") or {}).items():
        for kind in ("read", "insert"):
            for field in ("per_sec", "p99_ms"):
                value = latency(figures, kind, field)
                if value is not None:
                    out["%s %s %s" % (window, kind, field)] = value
    marks = {mark.get("kind"): mark.get("at_ms") for mark in event.get("marks") or []}
    converged = ((event.get("catchup") or {}).get("converged_ms"))
    if converged is not None:
        if marks.get("restart") is not None:
            out["caught up s after restart"] = (converged - marks["restart"]) / 1000
        down = marks.get("kill", marks.get("stop"))
        if down is not None:
            out["caught up s after kill"] = (converged - down) / 1000
    elif event:
        out["never caught up"] = 1
    return out


def restart_times(mem_dir):
    """How long a side-round's restart under the cell took, in seconds, from its `restart.txt`

    `reconfigure --force` prints `restarting` as it restarts the unit, `waiting for it to catch up`
    once every member sees the node up, and `back and caught up` once the node itself is; each line is
    kept with the unix second it came at.

    Arguments:
        mem_dir: the side-round's memory directory
    """
    path = os.path.join(mem_dir, "restart.txt")
    if not os.path.exists(path):
        return {}
    marks = {}
    for line in open(path):
        fields = line.split(None, 2)
        if len(fields) == 3 and fields[0] == "line":
            at, text = float(fields[1]), fields[2]
            for mark, said in (("restarting", "] restarting "), ("members", "waiting for it to catch up"), ("caught", "back and caught up")):
                if said in text and mark not in marks:
                    marks[mark] = at
    out = {}
    if "restarting" in marks and "members" in marks:
        out["restart to every member seeing it up s"] = marks["members"] - marks["restarting"]
    if "restarting" in marks and "caught" in marks:
        out["restart to caught up s"] = marks["caught"] - marks["restarting"]
    return out


def segments(mem_dir):
    """Each member's WAL segments and those handed to its compactors, each second, from `stats.json`

    Arguments:
        mem_dir: the side-round's memory directory
    """
    found = {}
    for name in ("stats.json", "stats.json.gz"):
        path = os.path.join(mem_dir, name)
        if not os.path.exists(path):
            continue
        opener = gzip.open if name.endswith(".gz") else open
        with opener(path, "rt") as handle:
            text = handle.read()
        decoder = json.JSONDecoder()
        index = 0
        while True:
            # each view one object, printed one after another, by as many watches as ran
            index = text.find("{", index)
            if index < 0:
                break
            try:
                view, index = decoder.raw_decode(text, index)
            except json.JSONDecodeError:
                index += 1
                continue
            for member in view.get("members") or []:
                stats = member.get("stats") or {}
                host, at = stats.get("hostname"), stats.get("at_ms")
                if host and at:
                    found.setdefault(host, {})[int(at / 1000)] = (stats.get("wal_segments"), stats.get("compacting_segments"))
        break
    return found


def wal_syncs(mem_dir):
    """Each member's WAL syncs over its busy seconds, from `stats.json`: the mean time a batch took to write and
    sync, the syncs a second and the appends a sync, each the median of the seconds it synced over 200 times (O147)

    Arguments:
        mem_dir: the side-round's memory directory
    """
    seconds = {}
    for name in ("stats.json", "stats.json.gz"):
        path = os.path.join(mem_dir, name)
        if not os.path.exists(path):
            continue
        opener = gzip.open if name.endswith(".gz") else open
        with opener(path, "rt") as handle:
            text = handle.read()
        decoder = json.JSONDecoder()
        index = 0
        while True:
            index = text.find("{", index)
            if index < 0:
                break
            try:
                view, index = decoder.raw_decode(text, index)
            except json.JSONDecodeError:
                index += 1
                continue
            for member in view.get("members") or []:
                stats = member.get("stats") or {}
                host, at = stats.get("hostname"), stats.get("at_ms")
                # a second the cell's writes were syncing, never an idle one between arms
                if host and at and (stats.get("wal_syncs_per_sec") or 0) > 200:
                    seconds.setdefault(host, {})[int(at / 1000)] = (
                        stats.get("wal_sync_ms"), stats.get("wal_syncs_per_sec"), stats.get("wal_appends_per_sync"))
        break
    out = {}
    for host, by_second in seconds.items():
        values = list(by_second.values())
        for index, label in ((0, "wal ms a batch written and synced"), (1, "wal syncs/s"), (2, "wal appends a sync")):
            picked = [value[index] for value in values if value[index] is not None]
            if picked:
                out["%s %s" % (label, host)] = statistics.median(picked)
    return out


def written_rates(run):
    """Each host's MiB written a second over a run to the devices its roots are on, summed

    The counters span the run's warm-up and its measured window together, as /proc/diskstats read
    before and after it does. They are a root's device's, an LV on the Zen1 hosts, which counts no
    flush: a WAL mode's flushes are read from the whole NVMe's samples instead (`nvme_flushes`).

    Arguments:
        run: the run
    """
    rates = {}
    for entry in run.get("devices") or []:
        devices = entry.get("devices") or []
        secs = max((device.get("secs") or 0 for device in devices), default=0)
        if secs:
            written = sum(device.get("written_bytes", 0) for device in devices)
            rates[entry.get("host")] = written / secs / (1 << 20)
    return rates


def nvme_flushes(mem_dir, host, low, high):
    """A host's whole NVMe's flushes a second between two times, from a side-round's samples

    The samples are m23-fall-sample.sh's, every host's /proc/diskstats each second; a flush is
    the 18th stat of a whole device's line (F138, O151). None without samples for the host.

    Arguments:
        mem_dir: the side-round's memory directory, where its samples are
        host: the host
        low: the window's start, unix seconds
        high: its end
    """
    path = os.path.join(mem_dir, "samples-%s.log.gz" % host)
    if not os.path.exists(path):
        return None
    points = []
    at = None
    with gzip.open(path, "rt") as handle:
        for line in handle:
            if line.startswith("@ "):
                at = float(line.split()[1])
                continue
            fields = line.split()
            if at is not None and len(fields) > 18 and fields[2] == "nvme0n1":
                points.append((at, int(fields[18])))
    inside = [point for point in points if low <= point[0] <= high]
    if len(inside) < 2 or inside[-1][0] <= inside[0][0]:
        return None
    return (inside[-1][1] - inside[0][1]) / (inside[-1][0] - inside[0][0])


def measured_window(run):
    """A run's measured window, unix seconds, from its start, its warm-up and its length

    Arguments:
        run: the run
    """
    started = run.get("started_at")
    if not started:
        return None
    start = datetime.datetime.fromisoformat(started.replace("Z", "+00:00")).timestamp()
    warm = ((run.get("warmup") or {}).get("secs")) or 0
    secs = ((run.get("measured") or {}).get("secs")) or 0
    return start + warm, start + warm + secs


def main(root, first="A", second="B"):
    """Print the report for one results directory

    Arguments:
        root: where the slim captures and memory directories are
        first: the side the other is compared with
        second: the side compared with it
    """
    rows = {}
    sides = {}
    for name in sorted(os.listdir(root)):
        found = re.match(r"cell-r(\d+)-([A-Z])-cell\.json$", name)
        if not found:
            continue
        round_, side = int(found.group(1)), found.group(2)
        capture = json.load(open(os.path.join(root, name)))
        mem_dir = os.path.join(root, "cell-r%d-%s-mem" % (round_, side))
        side_file = os.path.join(mem_dir, "side.txt")
        if os.path.exists(side_file):
            sides.setdefault(side, open(side_file).read().strip())
        figures = rows.setdefault(side, {})
        for arm in capture.get("arms", []):
            workload = arm_name(arm)
            for run in arm.get("runs", []):
                for name, value in event_figures(run).items():
                    figures.setdefault("%s %s" % (workload, name), []).append(value)
                measured = run.get("measured") or {}
                for kind in ("read", "insert"):
                    for field in ("per_sec", "p50_ms", "p99_ms", "p999_ms"):
                        value = latency(measured, kind, field)
                        if value is not None:
                            figures.setdefault("%s %s %s" % (workload, kind, field), []).append(value)
                # each host's writes a second over the run, and its whole NVMe's flushes a second over
                # the measured window where the side-round sampled them (F138)
                for host, written in written_rates(run).items():
                    figures.setdefault("%s MiB written/s %s" % (workload, host), []).append(written)
                    window = measured_window(run)
                    flushes = nvme_flushes(mem_dir, host, *window) if window else None
                    if flushes is not None:
                        figures.setdefault("%s NVMe flushes/s %s" % (workload, host), []).append(flushes)
        # the restart capture: the cell's measured window with hyperion restarted inside it (O149)
        restart_path = os.path.join(root, "cell-r%d-%s-restart.json" % (round_, side))
        if os.path.exists(restart_path):
            restart = json.load(open(restart_path))
            for arm in restart.get("arms", []):
                for run in arm.get("runs", []):
                    measured = run.get("measured") or {}
                    for kind in ("read", "insert"):
                        for field in ("per_sec", "p50_ms", "p99_ms", "p999_ms"):
                            value = latency(measured, kind, field)
                            if value is not None:
                                figures.setdefault("restart %s %s %s" % (arm_name(arm), kind, field), []).append(value)
                        # what the restart cost the cell beside the latencies: answers refused, and retried
                        summary = measured.get(kind) or {}
                        if summary:
                            errors = sum((summary.get("errors") or {}).values())
                            figures.setdefault("restart %s %s errors" % (arm_name(arm), kind), []).append(errors)
                            figures.setdefault("restart %s %s retried" % (arm_name(arm), kind), []).append(summary.get("retried") or 0)
            for host, peak in peak_resident(restart).items():
                figures.setdefault("restart peak resident MiB %s" % host, []).append(peak)
        for name, value in restart_times(mem_dir).items():
            figures.setdefault(name, []).append(value)
        for host, peak in peak_resident(capture).items():
            figures.setdefault("peak resident MiB %s" % host, []).append(peak)
        # what began each member's evictions over each arm, and its checks past its floor (O149)
        for field in ("evicted_by_budget", "evicted_by_resident", "evicted_at_floor", "floor_checks"):
            for (name, host), total in counted(capture, field).items():
                figures.setdefault("%s %s %s" % (name, field, host), []).append(total)
        # each member's WAL segments and those handed to its compactors, the most and the mean (O149)
        for host, seconds in segments(mem_dir).items():
            for index, label in ((0, "wal segments"), (1, "compacting segments")):
                values = [value[index] for value in seconds.values() if value[index] is not None]
                if values:
                    figures.setdefault("%s most %s" % (label, host), []).append(max(values))
                    figures.setdefault("%s mean %s" % (label, host), []).append(statistics.mean(values))
        # each member's WAL syncs over the side-round's busy seconds (O147)
        for name, value in wal_syncs(mem_dir).items():
            figures.setdefault(name, []).append(value)
        for (when, host), values in resident(mem_dir).items():
            for key in ("VmRSS", "RssAnon", "RssFile", "AnonHugePages"):
                if key in values:
                    figures.setdefault("%s %s MiB %s" % (key, when, host), []).append(values[key])
    if not rows:
        sys.exit("no cell captures under %s" % root)
    for side in sorted(sides):
        print("side %s" % sides[side])
    print()
    print("| figure | %s median [range] | %s median [range] | %s/%s | disjoint |" % (first, second, second, first))
    print("| --- | --- | --- | --- | --- |")
    names = sorted(set(rows.get(first, {})) | set(rows.get(second, {})))
    for name in names:
        a = median_range(rows.get(first, {}).get(name, []))
        b = median_range(rows.get(second, {}).get(name, []))
        cell = lambda figure: "-" if figure is None else "%.3f [%.3f, %.3f]" % figure
        ratio = "-" if not a or not b or not a[0] else "%.3f" % (b[0] / a[0])
        apart = "-" if not a or not b else ("yes" if disjoint(a, b) else "no")
        print("| %s | %s | %s | %s | %s |" % (name, cell(a), cell(b), ratio, apart))


if __name__ == "__main__":
    args = sys.argv[1:]
    # the pair of sides compared, A against B unless named
    pair = ("A", "B")
    if "--pair" in args:
        at = args.index("--pair")
        pair = tuple(args[at + 1].split(","))
        del args[at:at + 2]
    main(args[0] if args else "shoal-spike-scan/results/cell", *pair)
