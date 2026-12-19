"""O219's price read: the price each budgeted piece of a node's purge was sized by, by host, over the cell's arms

Reads every `cell-r<round>-<side>-cell.json` slim capture under a results directory (m23-lab.sh's CELL_ONLY
captures, fetched) and the price trace each host's node ran under beside it
(`cell-r<round>-<side>-mem/price-<host>.trace.gz`, PRICETRACE=1, `o219-price.bt`). A side whose nodes set no budget
prices no piece, so only a side with pieces is printed. For each arm's measured window, and both arms together, on each
host, its median and range over the side's rounds:

- the pieces priced a second, the share priced at none (the budget spent) and the share cut short of their run;
- a piece's mean units and the mean units its run's rest could have given it (`most`);
- the share of pieces priced from a whole budget that it paid for no unit past the call (`trapped`);
- the price's call part in µs and unit part in ns, as each piece read them;
- the episodes begun, paying the owed list and leaving their segment with nothing due, a second;
- the returns a second, their mean KiB and their mean µs.

Then, for each host over every second the side's traces hold: each thread's price as it read every 10 s (its
quantiles, and the share of readings at or past 45 µs a call), and the histograms the traces end with, summed: the
call's part, a piece's units, its run's rest, and each return's count and mean µs by its length in units.

Given a trace file in place of a directory, it prints the second part for that trace alone (an in-process check).

    python3 -I shoal-spike-scan/results/o219/lab-price-report.py ../shoal-benchmarks/shoal-spike-scan/results/o219/price/cell
"""

import datetime
import gzip
import json
import os
import re
import statistics
import sys

# the per-second line's fields, by name, after its unix second and monotonic millisecond
SECOND = re.compile(
    r"^(\d+) (\d+) P (\d+) (\d+) (\d+) (\d+) (\d+) (\d+) (\d+) (\d+) (-?\d+) (-?\d+) "
    r"E (\d+) (\d+) (\d+) R (\d+) (\d+) (\d+)$"
)
# a thread's price as a 10 s line printed it
PRICE = re.compile(r"^@(call_ns|unit_ns)\[(\d+)\]: (-?\d+)$")
# a histogram's title, and its rows: a range of a linear one, or a value of one keyed
TITLE = re.compile(r"^@(call_us|unit_hist|piece_units|piece_most):$")
ROW = re.compile(r"^\[(\d+)(?:, (\d+|\.\.\.))?\)?\]?\s+(\d+) \|")
KEYED = re.compile(r"^@(ret_n|ret_us)\[(\d+)\]: (\d+)$")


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
    """A host's price trace: its seconds by unix second, each thread's 10 s price readings, and its end's histograms

    Arguments:
        path: the trace, gzipped or not
    """
    seconds = {}
    readings = {"call_ns": [], "unit_ns": []}
    hists = {"call_us": {}, "unit_hist": {}, "piece_units": {}, "piece_most": {}}
    keyed = {"ret_n": {}, "ret_us": {}}
    current = None
    opener = gzip.open if path.endswith(".gz") else open
    with opener(path, "rt", errors="replace") as lines:
        for line in lines:
            line = line.rstrip("\n")
            second = SECOND.match(line)
            if second:
                current = None
                values = [int(value) for value in second.groups()]
                seconds[values[0]] = values[2:]
                continue
            price = PRICE.match(line)
            if price:
                current = None
                readings[price.group(1)].append(int(price.group(3)))
                continue
            title = TITLE.match(line)
            if title:
                current = hists[title.group(1)]
                continue
            pair = KEYED.match(line)
            if pair:
                current = None
                keyed[pair.group(1)][int(pair.group(2))] = int(pair.group(3))
                continue
            row = ROW.match(line)
            if row and current is not None:
                current[int(row.group(1))] = current.get(int(row.group(1)), 0) + int(row.group(3))
                continue
    return seconds, readings, hists, keyed


def figures(values_by_second):
    """The figures over some seconds of a trace, or None if it priced nothing in them

    Arguments:
        values_by_second: each second's fields after its two clocks
    """
    count = len(values_by_second)
    if not count:
        return None
    total = [sum(column) for column in zip(*values_by_second)]
    (asked, spent, pieces, units, most, cut, whole, trap, call_us, unit_ns,
     begun, paying, cleared, returns, returned, return_us) = total
    if not asked:
        return None
    return {
        "pieces priced/s": asked / count,
        "share priced at none": spent / asked,
        "share cut short of their run": cut / pieces if pieces else None,
        "units a piece": units / pieces if pieces else None,
        "units its run could give": most / pieces if pieces else None,
        "share of whole budgets trapped": trap / whole if whole else None,
        "call part us": call_us / asked,
        "unit part ns": unit_ns / asked,
        "episodes begun/s": begun / count,
        "episodes paying owed/s": paying / count,
        "segments left with nothing due/s": cleared / count,
        "returns/s": returns / count,
        "KiB a return": returned / 1024 / returns if returns else None,
        "us a return": return_us / returns if returns else None,
    }


def quantile(values, at):
    """A sorted list's value at a quantile, nearest rank

    Arguments:
        values: the sorted values
        at: the quantile, 0 to 1
    """
    return values[min(len(values) - 1, int(at * len(values)))]


def print_whole(name, traces):
    """Print a host's whole-run part: its threads' prices as read every 10 s, and its traces' end histograms summed

    Arguments:
        name: what the traces are of
        traces: the traces, as read_trace gives them
    """
    calls = sorted(value for trace in traces for value in trace[1]["call_ns"])
    units = sorted(value for trace in traces for value in trace[1]["unit_ns"])
    every = [values for trace in traces for values in trace[0].values()]
    whole = figures(every)
    print("#### %s" % name)
    print()
    if whole:
        print("Over every traced second: " + "; ".join(
            "%s %s" % (key, "-" if value is None else ("%.3f" % value if value < 10 else "%.1f" % value))
            for key, value in whole.items()))
        print()
    if calls:
        print("Each thread's price as read every 10 s (%d readings): call part p10 / p50 / p90 %.1f / %.1f / %.1f us, "
              "%.0f%% at or past 45 us; unit part p10 / p50 / p90 %d / %d / %d ns" % (
                  len(calls), quantile(calls, 0.1) / 1000, quantile(calls, 0.5) / 1000, quantile(calls, 0.9) / 1000,
                  100 * sum(1 for value in calls if value >= 45000) / len(calls),
                  quantile(units, 0.1), quantile(units, 0.5), quantile(units, 0.9)))
        print()
    # the end histograms, summed over the traces
    for key, label in (("call_us", "pieces by their call part, from us"), ("piece_units", "pieces by their units"),
                       ("piece_most", "pieces by their run's rest, units")):
        summed = {}
        for trace in traces:
            for bucket, count in trace[2][key].items():
                summed[bucket] = summed.get(bucket, 0) + count
        if summed:
            print("%s: %s" % (label, ", ".join("%d: %d" % (bucket, summed[bucket]) for bucket in sorted(summed))))
            print()
    counts = {}
    spent = {}
    for trace in traces:
        for length, count in trace[3]["ret_n"].items():
            counts[length] = counts.get(length, 0) + count
            spent[length] = spent.get(length, 0) + count * trace[3]["ret_us"].get(length, 0)
    if counts:
        print("returns by their units (33 past 32), count and mean us: %s" % ", ".join(
            "%d: %d at %.0f" % (length, counts[length], spent[length] / counts[length]) for length in sorted(counts)))
        print()


def main(root):
    """Print the report for one results directory

    Arguments:
        root: where the slim captures and memory directories are
    """
    rows = {}
    whole = {}
    for name in sorted(os.listdir(root)):
        found = re.match(r"cell-r(\d+)-([A-Z])-cell\.json$", name)
        if not found:
            continue
        round_, side = int(found.group(1)), found.group(2)
        capture = json.load(open(os.path.join(root, name)))
        mem_dir = os.path.join(root, "cell-r%d-%s-mem" % (round_, side))
        # every host's price trace beside the side-round
        traces = {}
        for trace_name in sorted(os.listdir(mem_dir)) if os.path.isdir(mem_dir) else []:
            host = re.match(r"price-(\w+)\.trace(\.gz)?$", trace_name)
            if host:
                traces[host.group(1)] = read_trace(os.path.join(mem_dir, trace_name))
        for host, trace in traces.items():
            whole.setdefault((side, host), []).append(trace)
        # each arm's measured window, and both arms' seconds together
        both = {}
        for arm in capture.get("arms", []):
            workload = arm_name(arm)
            for run in arm.get("runs", []):
                window = measured_window(run)
                if not window:
                    continue
                for host, trace in traces.items():
                    inside = [values for unix, values in trace[0].items() if window[0] < unix <= window[1]]
                    both.setdefault(host, []).extend(inside)
                    held = figures(inside)
                    if held is None:
                        continue
                    for key, value in held.items():
                        rows.setdefault(side, {}).setdefault("%s %s %s" % (workload, key, host), []).append(value)
        for host, inside in both.items():
            held = figures(inside)
            if held is None:
                continue
            for key, value in held.items():
                rows.setdefault(side, {}).setdefault("both arms %s %s" % (key, host), []).append(value)
    if not whole:
        sys.exit("no price traces under %s" % root)
    for side in sorted(rows):
        print("### Side %s, over the arms' windows" % side)
        print()
        print("| figure | median [range] |")
        print("| --- | --- |")
        for name in sorted(rows[side]):
            held = median_range(rows[side][name])
            if held is None:
                continue
            fmt = "%.3f [%.3f, %.3f]" if held[0] < 10 else "%.1f [%.1f, %.1f]"
            print("| %s | %s |" % (name, fmt % held))
        print()
        print("### Side %s, over every traced second" % side)
        print()
        for (whole_side, host), traces in sorted(whole.items()):
            if whole_side == side:
                print_whole("%s, %d side-rounds" % (host, len(traces)), traces)


if __name__ == "__main__":
    # a results directory, or a single trace for an in-process check
    if len(sys.argv) != 2:
        sys.exit(__doc__)
    if os.path.isfile(sys.argv[1]):
        print_whole(os.path.basename(sys.argv[1]), [read_trace(sys.argv[1])])
    else:
        main(sys.argv[1])
