#!/usr/bin/env python3
"""X24's report: what x24-lab.sh's rounds measured, as x24-report.md

    python3 -I shoal-spike-lane/results/x24-report.py ../shoal-benchmarks/shoal-spike-lane/results/x24

Every figure is the median of the rounds, the lowest and the highest in brackets, as X8's report
gives them. A cell whose holders waited on their rings, missed a write, or read back wrong, or an
object store capture that lost or failed anything, is set apart and counted in no figure. The
verdicts are the spike's three triggers (docs/src/future-work/volumes/spikes.md#x24-one-4-kib-write-three-ways
on the filesystem plan's pages), each traced to the cells it rests on.
"""

import json
import os
import re
import statistics
import sys

# a cell's file name: its round, leg and arm, and a lane cell's depth and blocks
LABEL = re.compile(r"^r(\d+)-(lab|loop|fwd)-(obj-default|obj-staged|through|back32|back0|fan|forward)(?:-d(\d+)-b(\d+))?\.json$")

# the arms in the order the tables give them, and what each is called
ARMS = ["obj-default", "obj-staged", "through", "back32", "back0"]
NAMES = {
    "obj-default": "object store, small_writes 64KiB",
    "obj-staged": "object store, small_writes 0 (staged)",
    "through": "lane write-through",
    "back32": "lane write-back, a flush every 32",
    "back0": "lane write-back, no flush",
    "fan": "fanned out",
    "forward": "forwarded through hyperion",
}

# the hosts each leg's holders are on, whose data devices a lane cell's device bytes are read from
HOLDER_HOSTS = {"lab": ["europa", "titan", "hyperion"], "loop": ["europa"], "fwd": ["hyperion", "europa"]}

# the object store's write and its copies
PATCH_BYTES = 4096
COPIES = 3


def load(path):
    """A JSON file, or None when it is missing or unreadable"""
    try:
        with open(path) as file:
            return json.load(file)
    except (OSError, ValueError):
        return None


def lane_cell(report, facts, leg):
    """One lane cell's figures and marks, from the writer's report and the cell's facts"""
    # what would keep the cell out of every figure
    marks = []
    if report["failures"]:
        marks.append("failures %d" % report["failures"])
    if any(holder["misses"] for holder in report["holders"]):
        marks.append("misses")
    read = report.get("read_back") or {}
    if read.get("mismatches"):
        marks.append("mismatches %d" % read["mismatches"])
    waits = sum(holder["ring_waits"] for holder in report["holders"])
    if waits:
        marks.append("ring_waits %d" % waits)
    # the bytes every holder journalled, and what the data devices under them wrote
    journalled = sum(holder["bytes_written"] for holder in report["holders"])
    device = None
    if facts and journalled:
        written = 0
        for host in HOLDER_HOSTS[leg]:
            written += ((facts["hosts"].get(host) or {}).get("data") or {}).get("written_bytes", 0)
        device = written / journalled
    own = statistics.mean(holder["device_bytes_per_byte"] for holder in report["holders"])
    # the via holder's own link, a byte written, when forwarded
    via = None
    if report["sending"] == "forward":
        first = [holder for holder in report["holders"] if holder["position"] == 0][0]
        sent = report["completed"] * report["write_bytes"]
        via = first["stats"].get("forward_bytes", 0) / sent if sent else None
    return {
        "p50": report["latency"]["p50"],
        "p99": report["latency"]["p99"],
        "p999": report["latency"]["p999"],
        "iops": report["iops"],
        "flush": report["flush"]["p50"] if report["flushes"] else None,
        "device": device,
        "own": own,
        "link": (report.get("link") or {}).get("tx_per_byte"),
        "via": via,
        "marks": marks,
    }


def object_cells(capture, leg):
    """Each object arm's figures and marks by its depth, from a bench capture"""
    cells = {}
    for arm in capture.get("arms", []):
        depth = arm["in_flight"]
        run = arm["runs"][0] if arm.get("runs") else None
        if run is None:
            continue
        patch = run["measured"]["kinds"].get("patch") or {}
        warm = run["warmup"]["kinds"].get("patch") or {}
        latency = patch.get("latency") or {}
        # what would keep the arm out of every figure
        marks = []
        if run.get("ended_early"):
            marks.append("ended early: %s" % run["ended_early"])
        if patch.get("errors"):
            marks.append("errors %s" % patch["errors"])
        if (run.get("verify") or {}).get("lost"):
            marks.append("lost %d" % run["verify"]["lost"])
        if not patch.get("ok"):
            marks.append("no write counted")
        # what every device under a root or pool wrote over the arm, a copy of a byte written
        written = sum(device["written_bytes"] for host in run.get("devices", []) for device in host["devices"])
        sent = (patch.get("ok", 0) + warm.get("ok", 0)) * PATCH_BYTES
        # what europa sent a byte written: br0's port, enp4s0, which the bench reads, or loopback
        europa = [host for host in run.get("devices", []) if host["host"] == "europa"]
        faces = ("lo",) if leg == "loop" else ("enp4s0", "br0")
        link = None
        if europa and sent:
            link = sum(face["sent_bytes"] for face in europa[0].get("interfaces", []) if face["name"] in faces[:1]) / sent
        cells[depth] = {
            "p50": latency.get("p50_ms", 0) * 1000,
            "p99": latency.get("p99_ms", 0) * 1000,
            "p999": latency.get("p999_ms", 0) * 1000,
            "iops": patch.get("per_sec", 0),
            "flush": None,
            "device": written / (sent * COPIES) if sent else None,
            "own": None,
            "link": link or None,
            "via": None,
            "marks": marks,
        }
    return cells


def gather(directory):
    """Every cell under a directory, as (leg, arm, depth, blocks) to {round: figures}"""
    cells = {}
    for name in sorted(os.listdir(directory)):
        match = LABEL.match(name)
        if not match:
            continue
        round_, leg, arm, depth, blocks = match.groups()
        data = load(os.path.join(directory, name))
        if data is None:
            continue
        facts = load(os.path.join(directory, name[: -len(".json")] + ".facts.json"))
        if arm.startswith("obj-"):
            for in_flight, figures in object_cells(data, leg).items():
                cells.setdefault((leg, arm, in_flight, PATCH_BYTES // 4096), {})[int(round_)] = figures
        else:
            cells.setdefault((leg, arm, int(depth), int(blocks)), {})[int(round_)] = lane_cell(data, facts, leg)
    return cells


def spread(rounds, key):
    """The median, lowest and highest of a figure over the rounds no mark set apart, or None"""
    values = [figures[key] for figures in rounds.values() if not figures["marks"] and figures[key] is not None]
    if not values:
        return None
    return (statistics.median(values), min(values), max(values), len(values))


def fmt(value):
    """A figure with as many significant digits as a table needs"""
    size = abs(value)
    if size == 0:
        return "0"
    if size >= 1000:
        return "%.0f" % value
    if size >= 100:
        return "%.1f" % value
    if size >= 1:
        return "%.2f" % value
    return "%.3f" % value


def show(figure):
    """A median with its range, or a dash"""
    if figure is None:
        return "-"
    return "%s [%s–%s]" % (fmt(figure[0]), fmt(figure[1]), fmt(figure[2]))


def faster(a, b, better):
    """Whether a beats b with the rounds' ranges disjoint: lower or higher is better"""
    if a is None or b is None:
        return False
    return a[2] < b[1] if better == "lower" else a[1] > b[2]


def blocks_name(blocks):
    """A write's size from its blocks of 4 KiB"""
    size = blocks * 4
    return "%d MiB" % (size // 1024) if size >= 1024 else "%d KiB" % size


def leg_tables(cells, leg, out):
    """The three ways on one leg: each depth's latency and rate, then bytes a byte"""
    depths = sorted({key[2] for key in cells if key[0] == leg})
    for depth in depths:
        out.append("### Depth %d: a 4 KiB write" % depth)
        out.append("")
        out.append("| Arm | p50 µs | p99 µs | p99.9 µs | writes a second | flush p50 µs | rounds |")
        out.append("| --- | --- | --- | --- | --- | --- | --- |")
        for arm in ARMS:
            rounds = cells.get((leg, arm, depth, 1))
            if not rounds:
                continue
            p50 = spread(rounds, "p50")
            out.append("| %s | %s | %s | %s | %s | %s | %d of %d |" % (
                NAMES[arm], show(p50), show(spread(rounds, "p99")), show(spread(rounds, "p999")),
                show(spread(rounds, "iops")), show(spread(rounds, "flush")), p50[3] if p50 else 0, len(rounds)))
        out.append("")
    out.append("### Device and link bytes a byte written")
    out.append("")
    out.append("Device bytes are what the data devices under the holders or the nodes wrote, over every copy "
               "of every byte written (a copy each holder or node keeps); the holders' own count is their "
               "journal's and chunks' bytes over what they journalled; the link is what europa sent a byte "
               "written: br0 as the writer reads it, its port enp4s0 as the bench reads it (europa's node "
               "sends its copies on there too), or loopback's lo on the loop leg.")
    out.append("")
    out.append("| Arm | Depth | device bytes a byte, a copy | the holders' own count | host link tx a byte |")
    out.append("| --- | --- | --- | --- | --- |")
    for arm in ARMS:
        for depth in depths:
            rounds = cells.get((leg, arm, depth, 1))
            if not rounds:
                continue
            out.append("| %s | %d | %s | %s | %s |" % (NAMES[arm], depth, show(spread(rounds, "device")),
                                                   show(spread(rounds, "own")), show(spread(rounds, "link"))))
    out.append("")


def fwd_tables(cells, out):
    """Forwarding against fanning out, by size, at each depth, and the size it wins from"""
    thresholds = {}
    depths = sorted({key[2] for key in cells if key[0] == "fwd"})
    for depth in depths:
        better, key = ("lower", "p50") if depth == 1 else ("higher", "iops")
        sizes = sorted({key_[3] for key_ in cells if key_[0] == "fwd" and key_[2] == depth})
        out.append("### Depth %d: judged by %s" % (depth, "p50" if depth == 1 else "writes a second"))
        out.append("")
        out.append("| Size | fan p50 µs | forward p50 µs | fan writes/s | forward writes/s | fan link tx a byte | "
                   "forward link tx a byte | via's forward bytes a byte | forward beats fan |")
        out.append("| --- | --- | --- | --- | --- | --- | --- | --- | --- |")
        wins = {}
        for size in sizes:
            fan = cells.get(("fwd", "fan", depth, size), {})
            fwd = cells.get(("fwd", "forward", depth, size), {})
            wins[size] = faster(spread(fwd, key), spread(fan, key), better)
            out.append("| %s | %s | %s | %s | %s | %s | %s | %s | %s |" % (
                blocks_name(size), show(spread(fan, "p50")), show(spread(fwd, "p50")), show(spread(fan, "iops")),
                show(spread(fwd, "iops")), show(spread(fan, "link")), show(spread(fwd, "link")),
                show(spread(fwd, "via")), "yes" if wins[size] else "no"))
        out.append("")
        # the smallest size from which forwarding wins at it and every larger size
        threshold = None
        for size in reversed(sizes):
            if not wins[size]:
                break
            threshold = size
        thresholds[depth] = threshold
    return thresholds


def verdicts(cells, thresholds, out):
    """The spike's three triggers, each with the cells it rests on"""
    out.append("## Verdicts")
    out.append("")
    # 1: write-through against the faster object store arm at depth one on the 970 EVO
    through = spread(cells.get(("lab", "through", 1, 1), {}), "p50")
    objects = [(arm, spread(cells.get(("lab", arm, 1, 1), {}), "p50")) for arm in ("obj-default", "obj-staged")]
    objects = [(arm, figure) for arm, figure in objects if figure]
    if through and objects:
        arm, best = min(objects, key=lambda pair: pair[1][0])
        ratio = best[0] / through[0]
        low, high = best[1] / through[2], best[2] / through[1]
        disjoint = faster(through, best, "lower")
        out.append("1. **Write-through against the object store, depth 1, the 970 EVO (lab):** the faster object "
                   "arm is %s at p50 %s µs, against write-through's %s µs: **%sx** (%s to %s over the rounds' "
                   "ranges), the intervals %s. The trigger is under 2x: **%s**." % (
                       NAMES[arm], show(best), show(through), fmt(ratio), fmt(low), fmt(high),
                       "disjoint" if disjoint else "overlapping",
                       "not met, the lane's case stands" if ratio >= 2 else "met, the lane's case goes back to the user"))
    else:
        out.append("1. **Write-through against the object store:** not every cell it needs is there.")
    # 2: write-back against write-through on the Optane
    lines = []
    for depth, key, better in ((1, "p50", "lower"), (32, "iops", "higher")):
        through = spread(cells.get(("loop", "through", depth, 1), {}), key)
        back = spread(cells.get(("loop", "back0", depth, 1), {}), key)
        if not (through and back):
            continue
        gain = (1 - back[0] / through[0]) if better == "lower" else (back[0] / through[0] - 1)
        lines.append("at depth %d write-back's %s is %s against write-through's %s, %s%% %s, %s" % (
            depth, "p50 µs" if key == "p50" else "writes a second", show(back), show(through), fmt(gain * 100),
            "better", "within 10%" if gain < 0.10 else "past 10%"))
    if lines:
        within = all("within 10%" in line for line in lines)
        out.append("2. **Write-back against write-through on the Optane (loop):** %s. The trigger is within "
                   "10%%: **%s**." % ("; ".join(lines), "met, write-back is not worth offering on devices like it"
                                      if within else "not met, write-back stays a named setting"))
    else:
        out.append("2. **Write-back against write-through on the Optane:** not every cell it needs is there.")
    # 3: the size from which forwarding beats fanning out on 1 GbE
    if thresholds:
        parts = ["at depth %d %s" % (depth, "from %s" % blocks_name(size) if size else "never")
                 for depth, size in sorted(thresholds.items())]
        never = all(size is None or size >= 256 for size in thresholds.values())
        out.append("3. **Forwarding against fanning out on 1 GbE (fwd):** forwarding wins, its interval disjoint at "
                   "that size and every larger one, %s. The trigger is never below a stripe: **%s**." % (
                       "; ".join(parts), "met, the hybrid is dropped" if never else "not met, the hybrid keeps its threshold"))
    else:
        out.append("3. **Forwarding against fanning out:** not every cell it needs is there.")
    out.append("")


def set_apart(cells, out):
    """Every cell some mark kept out of the figures, with its marks"""
    rows = []
    for (leg, arm, depth, blocks), rounds in sorted(cells.items()):
        for round_, figures in sorted(rounds.items()):
            if figures["marks"]:
                rows.append("| r%d | %s | %s | %d | %s | %s |" % (round_, leg, arm, depth, blocks_name(blocks),
                                                               "; ".join(figures["marks"])))
    out.append("## Cells set apart")
    out.append("")
    if not rows:
        out.append("None: every cell took every write, read back as written, and waited on no ring.")
    else:
        out.append("| Round | Leg | Arm | Depth | Size | Why |")
        out.append("| --- | --- | --- | --- | --- | --- |")
        out.extend(rows)
    out.append("")


def main():
    """Read every cell under the directory given, and print the report"""
    directory = sys.argv[1]
    cells = gather(directory)
    rounds = sorted({round_ for figures in cells.values() for round_ in figures})
    out = ["# X24 report", ""]
    # a cell is an arm at a depth and a size in a round, and one object store run gives a cell at each depth
    out.append("%d cells over %d rounds (an object store run gives a cell at each depth); every figure is the median "
               "of the rounds with the lowest and the highest in brackets, set-apart cells left out. Hosts, devices "
               "and builds are in x24-facts.txt; the predictions, written first, are x24-predictions.md."
               % (sum(len(figures) for figures in cells.values()), len(rounds)))
    out.append("")
    titles = {"lab": "lab: the 970 EVO behind 1 GbE, the writer on europa",
              "loop": "loop: the Optane on europa's loopback"}
    for leg in ("lab", "loop"):
        if any(key[0] == leg for key in cells):
            out.append("## " + titles[leg])
            out.append("")
            leg_tables(cells, leg, out)
    thresholds = {}
    if any(key[0] == "fwd" for key in cells):
        out.append("## fwd: forwarding through hyperion against fanning out from titan, 1 GbE, write-through")
        out.append("")
        thresholds = fwd_tables(cells, out)
    verdicts(cells, thresholds, out)
    set_apart(cells, out)
    print("\n".join(out))


if __name__ == "__main__":
    main()
