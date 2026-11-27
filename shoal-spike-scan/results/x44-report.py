"""X44's device evidence, side by side: what each side's setting did to the hosts' drives

Reads an m23-lab.sh BIGCELL_ONLY run's results directory: each side-round's side (`m23/m23-r<n>-side.txt`), its
Big round's device snapshots and disks (`samples/m23-r<n>-samples/devices.txt`, `disks.txt`) and its cell round's
(`cell/cell-r<n>-<side>-mem/devices.txt`), every snapshot m23-dev-snap.sh's. A round's snapshots are taken after
its bootstrap (`start`), before its measured capture (`capture`) and after it (`end`), so each round has two windows:
`load`, the preload and the restart, and `capture`, the arms the A/B is judged on.

For each window, host and side it prints, of the drive the host's archives are on:
- its completed requests a second (reads, writes, discards and flushes) and its flushes a second;
- its controller's interrupts a completed request, which polled queues lower by the requests they complete;
- the device its WAL is on, where that is the null device: its writes and flushes a second;
- the drive's queues by type, whether its archives' device polls and which cpus took the NIC's interrupts, as the
  window began;
and the null device's largest use in any snapshot.

    python3 -I shoal-spike-scan/results/x44-report.py shoal-spike-scan/results/x44
"""

import os
import re
import statistics
import sys


def parse_snaps(path):
    """Every snapshot in a devices.txt, in order

    Arguments:
        path: the file m23-lab.sh's dev_snap appended to
    """
    snaps = []
    current = None
    with open(path) as handle:
        for line in handle:
            fields = line.split()
            if not fields:
                continue
            if fields[0] == "@":
                # a snapshot begins: its time, its host and its label
                current = {"at": float(fields[1]), "host": fields[2], "label": fields[3] if len(fields) > 3 else "",
                           "disks": {}, "irqs": {}, "poll": {}, "queues": {}, "nic": [], "null_used": None}
                snaps.append(current)
            elif current is None:
                continue
            elif fields[0] == "disk" and len(fields) >= 19:
                # the diskstats line after its major and minor: the name, then its counters
                current["disks"][fields[3]] = [int(value) for value in fields[4:]]
            elif fields[0] == "irq" and len(fields) == 3:
                current["irqs"][fields[1]] = int(fields[2])
            elif fields[0] == "poll" and len(fields) == 3:
                current["poll"][fields[1]] = int(fields[2])
            elif fields[0] == "queues":
                current["queues"][fields[1]] = " ".join(fields[2:])
            elif fields[0] == "nic" and len(fields) == 4:
                # a NIC interrupt's effective cpu, which a boot chooses afresh
                current["nic"].append(fields[3])
            elif fields[0] == "null_used" and len(fields) == 2:
                current["null_used"] = int(fields[1])
    return snaps


def completed(stats):
    """A diskstats line's completed requests: reads, writes, discards and flushes

    Arguments:
        stats: the counters after the name
    """
    # reads 0, writes 4, discards 11, flushes 15
    flushes = stats[15] if len(stats) > 15 else 0
    discards = stats[11] if len(stats) > 11 else 0
    return stats[0] + stats[4] + discards + flushes


def flushes(stats):
    """A diskstats line's completed flushes, or 0 on a kernel that counts none

    Arguments:
        stats: the counters after the name
    """
    return stats[15] if len(stats) > 15 else 0


def window(first, last, disk, wal):
    """One host's figures between two of its snapshots

    Arguments:
        first: the snapshot the window begins at
        last: the one it ends at
        disk: the whole drive the host's archives are on
        wal: the null device its WAL is on, or None
    """
    secs = last["at"] - first["at"]
    if secs <= 0 or disk not in first["disks"] or disk not in last["disks"]:
        return None
    # the controller is the drive's name less its namespace
    controller = re.sub(r"n[0-9]+$", "", disk)
    requests = completed(last["disks"][disk]) - completed(first["disks"][disk])
    figures = {
        "requests/s": requests / secs,
        "flushes/s": (flushes(last["disks"][disk]) - flushes(first["disks"][disk])) / secs,
        "irq/request": None,
        "wal writes/s": None,
        "wal flushes/s": None,
    }
    if controller in first["irqs"] and controller in last["irqs"] and requests > 0:
        interrupts = last["irqs"][controller] - first["irqs"][controller]
        # a controller bound or booted again inside a window counts from nothing
        if interrupts >= 0:
            figures["irq/request"] = interrupts / requests
    if wal and wal in first["disks"] and wal in last["disks"]:
        figures["wal writes/s"] = (last["disks"][wal][4] - first["disks"][wal][4]) / secs
        figures["wal flushes/s"] = (flushes(last["disks"][wal]) - flushes(first["disks"][wal])) / secs
    return figures


def round_disks(samples_dir):
    """Each host's archives' drive in a Big round, from its disks.txt

    Arguments:
        samples_dir: the round's samples directory
    """
    disks = {}
    path = os.path.join(samples_dir, "disks.txt")
    if os.path.exists(path):
        with open(path) as handle:
            for line in handle:
                fields = line.split()
                if len(fields) == 3:
                    disks[fields[0]] = fields[2]
    return disks


def read_round(path, disks):
    """A round's windows by host, its drives' queues and polling as each window began, and its null device's peak

    Arguments:
        path: the round's devices.txt
        disks: each host's archives' drive
    """
    snaps = parse_snaps(path)
    by_host = {}
    for snap in snaps:
        by_host.setdefault(snap["host"], {})[snap["label"]] = snap
    result = {}
    for host, labelled in by_host.items():
        disk = disks.get(host)
        if not disk:
            continue
        # the null device a Zen1 host's WAL is on, where the round's snapshots name one
        wal = next((name for name in labelled.get("start", {}).get("disks", {}) if name.startswith("nullb")), None)
        entry = {"windows": {}, "null_peak": None}
        for name, begin, end in (("load", "start", "capture"), ("capture", "capture", "end")):
            if begin in labelled and end in labelled:
                entry["windows"][name] = window(labelled[begin], labelled[end], disk, wal)
        state = labelled.get("capture") or labelled.get("start")
        if state:
            polled = [device for device, value in state["poll"].items() if value]
            entry["queues"] = state["queues"].get(disk, "")
            entry["polled"] = ",".join(sorted(polled)) or "none"
            entry["nic"] = ",".join(state["nic"]) or "-"
        used = [snap["null_used"] for snap in labelled.values() if snap["null_used"] is not None]
        if used:
            entry["null_peak"] = max(used)
        result[host] = entry
    return result


def side_of(path):
    """A side-round's side, the second word of its side.txt

    Arguments:
        path: the side file
    """
    with open(path) as handle:
        return handle.read().split()[1].rstrip(":")


def fmt(value):
    """A figure for a table: three significant figures, or a dash

    Arguments:
        value: the figure or None
    """
    if value is None:
        return "-"
    return "%.3g" % value


def summary(values):
    """A median and its range, or a dash

    Arguments:
        values: the figures, None left out
    """
    values = [value for value in values if value is not None]
    if not values:
        return "-"
    return "%s [%s, %s]" % (fmt(statistics.median(values)), fmt(min(values)), fmt(max(values)))


def main(root):
    """Print every round's device figures, then each side's, by leg, window and host

    Arguments:
        root: the run's results directory
    """
    rounds = []
    m23_dir = os.path.join(root, "m23")
    for name in sorted(os.listdir(m23_dir)):
        match = re.fullmatch(r"m23-r([0-9]+)-side\.txt", name)
        if not match:
            continue
        number = int(match.group(1))
        side = side_of(os.path.join(m23_dir, name))
        samples_dir = os.path.join(root, "samples", "m23-r%d-samples" % number)
        disks = round_disks(samples_dir)
        legs = {}
        big = os.path.join(samples_dir, "devices.txt")
        if os.path.exists(big):
            legs["big"] = read_round(big, disks)
        cell = os.path.join(root, "cell", "cell-r%d-%s-mem" % (number, side), "devices.txt")
        if os.path.exists(cell):
            legs["cell"] = read_round(cell, disks)
        rounds.append((number, side, legs))
    rounds.sort()
    names = ["requests/s", "flushes/s", "irq/request", "wal writes/s", "wal flushes/s"]
    print("### Every round's drives\n")
    print("| Round | Side | Leg | Window | Host | " + " | ".join(names) + " | Queues | Polled | NIC cpus | Null peak GiB |")
    print("| --- " * (10 + len(names)) + "|")
    for number, side, legs in rounds:
        for leg, hosts in sorted(legs.items()):
            for host, entry in sorted(hosts.items()):
                for window_name, figures in entry["windows"].items():
                    if figures is None:
                        continue
                    peak = entry["null_peak"]
                    print("| %d | %s | %s | %s | %s | %s | %s | %s | %s | %s |" % (
                        number, side, leg, window_name, host, " | ".join(fmt(figures[name]) for name in names),
                        entry.get("queues", ""), entry.get("polled", ""), entry.get("nic", "-"),
                        fmt(peak / (1 << 30)) if peak else "-"))
    print("\n### By side, median [range] over the side's rounds\n")
    print("| Leg | Window | Host | Side | " + " | ".join(names) + " |")
    print("| --- " * (4 + len(names)) + "|")
    keys = sorted({(leg, window_name, host) for _, _, legs in rounds for leg, hosts in legs.items()
                   for host, entry in hosts.items() for window_name in entry["windows"]})
    sides = sorted({side for _, side, _ in rounds})
    for leg, window_name, host in keys:
        for side in sides:
            rows = [legs[leg][host]["windows"].get(window_name) for _, s, legs in rounds
                    if s == side and leg in legs and host in legs[leg]]
            rows = [row for row in rows if row]
            if not rows:
                continue
            print("| %s | %s | %s | %s | %s |" % (leg, window_name, host, side,
                                                  " | ".join(summary([row[name] for row in rows]) for name in names)))


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit("usage: x44-report.py <results directory>")
    main(sys.argv[1])
