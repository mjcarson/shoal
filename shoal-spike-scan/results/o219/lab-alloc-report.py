"""O219's lab leg: each node's returns to the kernel through the cell's arms, side A against side B

Reads every `cell-r<round>-<side>-cell.json` slim capture under a results directory (m23-lab.sh's
CELL_ONLY captures, fetched) and the allocator trace each host's node ran under beside it
(`cell-r<round>-<side>-mem/bursts-<host>.trace.gz`, ALLOCTRACE=1, `o195-bursts.bt`). For each arm's
measured window, and both arms together, on each host, it prints:

- the bursts of returns past 100 µs and past 500 µs, and the runs of more than one return past 100 µs;
- the longest burst and the longest single return;
- the returns, the MiB returned, the TLB shootdowns sent and the node's page faults, a second.

Each figure is printed as its median and range over each side's rounds, the ratio of the medians, B over
A, and whether the ranges are disjoint, as `cell-ab-report.py` prints its own.

The trace's line a second carries its unix second and the monotonic clock's millisecond, read together.
Its counts are taken over the seconds inside the window. A burst's own line, stamped on the monotonic
clock, is placed by the offset those pairs give.

    python3 -I shoal-spike-scan/results/o219/lab-alloc-report.py ../shoal-benchmarks/shoal-spike-scan/results/o219/lab/cell
"""

import datetime
import gzip
import json
import os
import re
import statistics
import sys

# a mebibyte
MIB = 1024 * 1024


def median_range(values):
    """A list's median and range, or None for an empty list

    Arguments:
        values: the values
    """
    # only the values a round had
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


def arm_name(arm):
    """An arm's name in the report: its workload beside no event, its workload and event beside one

    Arguments:
        arm: the arm
    """
    # the workload, and the event beside it when there is one
    workload = arm.get("workload") or arm["id"].split("/")[0]
    parts = arm.get("id", "").split("/")
    event = parts[2] if len(parts) > 2 else "none"
    return workload if event == "none" else "%s/%s" % (workload, event)


def measured_window(run):
    """A run's measured window, unix seconds, from its start, its warm-up and its length

    Arguments:
        run: the run
    """
    # the run's start, then past its warm-up for its measured seconds
    started = run.get("started_at")
    if not started:
        return None
    start = datetime.datetime.fromisoformat(started.replace("Z", "+00:00")).timestamp()
    warm = ((run.get("warmup") or {}).get("secs")) or 0
    secs = ((run.get("measured") or {}).get("secs")) or 0
    return start + warm, start + warm + secs


def read_trace(path):
    """A host's trace: its seconds by their unix second, its bursts past 50 µs, and the clocks' offset

    Arguments:
        path: the trace, gzipped or not
    """
    seconds = {}
    bursts = []
    offsets = []
    opener = gzip.open if path.endswith(".gz") else open
    with opener(path, "rt", errors="replace") as lines:
        for line in lines:
            fields = line.split()
            # a burst past 50 µs: its end on the monotonic clock, its span and its calls
            if len(fields) >= 8 and fields[0] == "b":
                bursts.append((int(fields[1]), int(fields[2]), int(fields[5])))
            # a second's line: its unix second and monotonic millisecond, then its counts
            elif len(fields) >= 20 and fields[0].isdigit() and fields[2] == "B":
                unix, mono = int(fields[0]), int(fields[1])
                # the unix second is cut down to its second, so the largest offset is the nearest
                offsets.append(unix * 1000 - mono)
                seconds[unix] = {
                    "over100": int(fields[4]),
                    "over500": int(fields[5]),
                    "longest": int(fields[6]),
                    "returns": int(fields[8]),
                    "bytes": int(fields[9]),
                    "longest_return": int(fields[11]),
                    "sent": int(fields[17]),
                    "faults": int(fields[19]),
                }
    return seconds, bursts, (max(offsets) if offsets else None)


def window_figures(trace, low, high):
    """A host's figures over a window, or None if its trace holds no second of it

    Arguments:
        trace: what read_trace gave
        low: the window's start, unix seconds
        high: its end
    """
    seconds, bursts, offset = trace
    # the seconds whose line closed inside the window
    inside = [figures for unix, figures in seconds.items() if low < unix <= high]
    if not inside or offset is None:
        return None
    count = len(inside)
    # the runs of more than one return past 100 µs, by their end placed on the unix clock
    runs = sum(1 for end, span, calls in bursts
               if span > 100 and calls > 1 and low * 1000 <= end + offset < high * 1000)
    return {
        "bursts past 100 us": sum(second["over100"] for second in inside),
        "bursts past 500 us": sum(second["over500"] for second in inside),
        "runs of returns past 100 us": runs,
        "longest burst us": max(second["longest"] for second in inside),
        "longest return us": max(second["longest_return"] for second in inside),
        "returns/s": sum(second["returns"] for second in inside) / count,
        "MiB returned/s": sum(second["bytes"] for second in inside) / MIB / count,
        "TLB sent/s": sum(second["sent"] for second in inside) / count,
        "faults/s": sum(second["faults"] for second in inside) / count,
    }


def main(root, first="A", second="B"):
    """Print the report for one results directory

    Arguments:
        root: where the slim captures and memory directories are
        first: the side the other is compared with
        second: the side compared with it
    """
    rows = {}
    sides = {}
    missing = []
    for name in sorted(os.listdir(root)):
        found = re.match(r"cell-r(\d+)-([A-Z])-cell\.json$", name)
        if not found:
            continue
        round_, side = int(found.group(1)), found.group(2)
        capture = json.load(open(os.path.join(root, name)))
        mem_dir = os.path.join(root, "cell-r%d-%s-mem" % (round_, side))
        # the side's build and environment, once
        side_file = os.path.join(mem_dir, "side.txt")
        if os.path.exists(side_file):
            sides.setdefault(side, open(side_file).read().strip())
        figures = rows.setdefault(side, {})
        # every host's trace beside the side-round
        traces = {}
        for trace_name in sorted(os.listdir(mem_dir)) if os.path.isdir(mem_dir) else []:
            host = re.match(r"bursts-(\w+)\.trace(\.gz)?$", trace_name)
            if host:
                traces[host.group(1)] = read_trace(os.path.join(mem_dir, trace_name))
        if not traces:
            missing.append("r%d-%s" % (round_, side))
            continue
        # each arm's measured window, and both arms' counts together
        both = {}
        for arm in capture.get("arms", []):
            workload = arm_name(arm)
            for run in arm.get("runs", []):
                window = measured_window(run)
                if not window:
                    continue
                for host, trace in traces.items():
                    held = window_figures(trace, *window)
                    if held is None:
                        missing.append("r%d-%s %s %s" % (round_, side, workload, host))
                        continue
                    for key, value in held.items():
                        figures.setdefault("%s %s %s" % (workload, key, host), []).append(value)
                    # the counts summed and the longest kept over both arms
                    total = both.setdefault(host, {})
                    for key in ("bursts past 100 us", "bursts past 500 us", "runs of returns past 100 us"):
                        total[key] = total.get(key, 0) + held[key]
                    for key in ("longest burst us", "longest return us"):
                        total[key] = max(total.get(key, 0), held[key])
        for host, total in both.items():
            for key, value in total.items():
                figures.setdefault("both arms %s %s" % (key, host), []).append(value)
    if not rows:
        sys.exit("no cell captures under %s" % root)
    for side in sorted(sides):
        print("side %s" % sides[side])
    if missing:
        print()
        print("no trace for: %s" % ", ".join(missing))
    print()
    print("| figure | %s median [range] | %s median [range] | %s/%s | disjoint |" % (first, second, second, first))
    print("| --- | --- | --- | --- | --- |")
    names = sorted(set(rows.get(first, {})) | set(rows.get(second, {})))
    for name in names:
        a = median_range(rows.get(first, {}).get(name, []))
        b = median_range(rows.get(second, {}).get(name, []))
        cell = lambda figure: "-" if figure is None else "%.1f [%.1f, %.1f]" % figure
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
