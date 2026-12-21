#!/usr/bin/env python3
"""Item 488's trace: each device's learned scan cost a byte through an ordered read of whole rows beside the cell, and
what its pace did, a run of m27-exit-lab.sh's rounds at a time.

    python3 -I shoal-spike-scan/results/i488/costs.py [--windows N] [--capture entries] <captures> [<captures> ...]

Each <captures> holds a run's rounds, `m27-r<round>-rows.json` as m27-exit-lab.sh fetches them or `m27-r<round>-rows/` as
a run writes them; `--capture entries` reads each round's entries capture in their place, the read of entries beside
the cell. For every round's rows
capture it prints the ordered read's rows (or entries) a second during the cell (the window m27-exit-report.py reads), then for each
member, from its own figures a second from the read's request to the capture's end:

- its learned cost a byte (`cost_ps`) in nanoseconds at twelve points evenly through those seconds, the first at the
  request, so a cost that never falls is told from one that fell late;
- its device's scan busy milliseconds a second, against the share of 75;
- the bytes its scans took a second in the device's idle time and on its trickle, in KB;
- how long its pages' takes waited for the device, in seconds over the capture;
- the reads its devices took for wakes a second, and those of them that taught, where the build counts them
  (item 488's figures; `-` before).

With `--windows N` it prints instead, for each member, the same seconds cut into N windows: the cost at each window's
end, the reads taken for wakes a second and the scan's archive reads a second (`scan.reads`, its pages' runs and
chains; its maps' reads apart) beside them, and its busy milliseconds a second, so a cost held flat can be read against
the share of its reads taken for wakes.

A node's figures carry its dearest device's cost alone, which on M27's side cluster is the one device its scans read.
"""

import json
import pathlib
import sys

MEMBERS = ("titan", "hyperion", "europa")
# the points a capture's cost is read at, evenly from the read's request to its last sample
POINTS = 12


def rows_run(capture):
    """The cell's run beside the ordered read in a rows capture, or None

    # Arguments

    * `capture` - The capture, as m27-exit-lab.sh fetched it
    """
    # the cell's arm with the read beside it, never its arm alone before it
    for arm in capture.get("arms", []):
        if arm.get("id", "").startswith("rw50") and arm.get("id", "").endswith("/scan") and arm.get("runs"):
            return arm["runs"][0]
    return None


def per_second(first, last, key, secs):
    """A figure counted since the node started, over the seconds between two of its samples, or None where the build
    does not count it

    # Arguments

    * `first` - The member's figures at the first sample
    * `last` - The member's figures at the last sample
    * `key` - The figure
    * `secs` - The seconds between them
    """
    if key not in last:
        return None
    return (last[key] - first.get(key, 0)) / secs


def trace(path):
    """One round's rows capture as lines: its rows a second, then each member's costs and pace

    # Arguments

    * `path` - The capture's file
    """
    with open(path, encoding="utf-8") as handle:
        run = rows_run(json.load(handle))
    if run is None:
        return [f"  {path.name}: no run of the cell beside the read"]
    event = run.get("event") or {}
    during = (event.get("windows") or {}).get("during") or {}
    rate = (during.get("scan") or {}).get("rows_per_sec")
    # the read's request, from which its devices' figures are read
    asked = next((mark.get("at_ms") for mark in event.get("marks") or [] if mark.get("kind") == "requested"), None)
    series = [sample for sample in run.get("server_series") or [] if "scans" in sample]
    if asked is not None:
        series = [sample for sample in series if sample.get("at_ms", 0) >= asked]
    if len(series) < 2:
        return [f"  {path.name}: read a second {rate}, too few figures a second"]
    secs = max((series[-1]["at_ms"] - series[0]["at_ms"]) / 1000.0, 1.0)
    # the samples the cost is read at, the first and the last among them
    points = [series[round(i * (len(series) - 1) / (POINTS - 1))] for i in range(POINTS)]
    lines = [f"  {path.name}: read a second {rate:.0f}" if rate is not None else f"  {path.name}: no read a second",
             f"    over {secs:.0f} s of figures from the read's request"]
    for member in MEMBERS:
        first, last = series[0]["scans"].get(member), series[-1]["scans"].get(member)
        if not first or not last:
            continue
        costs = [round((point["scans"].get(member) or {}).get("cost_ps", 0) / 1000) for point in points]
        busy = per_second(first, last, "busy_us", secs) / 1000.0
        idle = per_second(first, last, "idle_bytes", secs) / 1000.0
        trickled = per_second(first, last, "trickled_bytes", secs) / 1000.0
        waited = (last.get("take_wait_us", 0) - first.get("take_wait_us", 0)) / 1e6
        wakes = per_second(first, last, "wake_reads", secs)
        taught = per_second(first, last, "wake_reads_taught", secs)
        lines.append(f"    {member:9} cost ns {costs}")
        lines.append(f"    {'':9} busy {busy:.1f} ms/s, idle {idle:.0f} KB/s, trickled {trickled:.0f} KB/s, takes waited "
                     f"{waited:.0f} s, wakes {'-' if wakes is None else f'{wakes:.1f}'}/s, taught "
                     f"{'-' if taught is None else f'{taught:.1f}'}/s")
    return lines


def windowed(path, count):
    """One round's rows capture cut into windows as lines: each member's cost, wakes, reads and busy time a window

    # Arguments

    * `path` - The capture's file
    * `count` - How many windows the read's seconds are cut into
    """
    with open(path, encoding="utf-8") as handle:
        run = rows_run(json.load(handle))
    if run is None:
        return [f"  {path.name}: no run of the cell beside the read"]
    event = run.get("event") or {}
    asked = next((mark.get("at_ms") for mark in event.get("marks") or [] if mark.get("kind") == "requested"), None)
    series = [sample for sample in run.get("server_series") or [] if "scans" in sample]
    if asked is not None:
        series = [sample for sample in series if sample.get("at_ms", 0) >= asked]
    # every window's last sample is the next one's first, the last the read's last
    step = (len(series) - 1) // count
    if step < 1:
        return [f"  {path.name}: too few figures a second"]
    lines = [f"  {path.name}"]
    for member in MEMBERS:
        lines.append(f"    {member}")
        for at in range(0, step * count, step):
            first, last = series[at]["scans"].get(member), series[at + step]["scans"].get(member)
            if not first or not last:
                continue
            secs = max((series[at + step]["at_ms"] - series[at]["at_ms"]) / 1000.0, 1.0)
            since = (series[at]["at_ms"] - series[0]["at_ms"]) / 1000.0
            wakes = per_second(first, last, "wake_reads", secs)
            taught = per_second(first, last, "wake_reads_taught", secs)
            reads = per_second(first.get("scan") or {}, last.get("scan") or {}, "reads", secs)
            busy = per_second(first, last, "busy_us", secs) / 1000.0
            lines.append(f"      from {since:5.0f} s: cost {last.get('cost_ps', 0) / 1000:5.0f} ns, wakes "
                         f"{'-' if wakes is None else f'{wakes:6.1f}'}/s, taught {'-' if taught is None else f'{taught:6.1f}'}/s, "
                         f"reads {'-' if reads is None else f'{reads:6.1f}'}/s, busy {busy:5.1f} ms/s")
    return lines


def main():
    """Every named run's rounds, a block each, traced or cut into windows"""
    args = sys.argv[1:]
    # how many windows a capture is cut into, none to trace it at twelve points, and which capture of a round
    count, capture = None, "rows"
    while args[:1] in (["--windows"], ["--capture"]):
        if args[0] == "--windows":
            count = int(args[1])
        else:
            capture = args[1]
        args = args[2:]
    if not args:
        sys.exit(__doc__)
    for root in args:
        print(f"== {root}")
        # a fetched capture is its bench.json alone, a run's own a directory holding it
        for path in sorted(pathlib.Path(root).glob(f"m27-r*-{capture}*")):
            path = path if path.is_file() else path / "bench.json"
            if path.exists():
                print("\n".join(trace(path) if count is None else windowed(path, count)))


if __name__ == "__main__":
    main()
