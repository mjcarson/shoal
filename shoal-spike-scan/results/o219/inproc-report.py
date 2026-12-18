#!/usr/bin/env python3
"""O219's in-process report: what_a_merge_holds's runs a side of the libmimalloc-sys fork's purge budget, from
inproc.sh's output. O195's report with O219's sides and its second gate.

    python3 -I shoal-spike-scan/results/o219/inproc-report.py <runs directory> [baseline side]

The directory holds a run's files as `<side>-r<round>.{jsonl,trace,env,txt}` (inproc.sh), a side whose name begins
with `x` run by inproc.sh's other build (`ALT_BIN`) at the settings of the side it names. Each run's trace
(o195-bursts.bt) is cut to its window on the monotonic clock (the run line's `window_mono_ns`): its bursts and other
madvises past 50 µs by their end, and its lines a second by the second they close. A *return* is a madvise of
MADV_DONTNEED or MADV_FREE or a munmap, the allocator handing memory back, and a *burst* a thread's returns back to
back, which is what holds a poll. For each side, the median and range over its rounds of:

- the bursts past 100 µs a run and past 500 µs, the longest, its calls and bytes, and the cpus a burst past 100 µs
  held;
- the returns a second, the MiB returned a second and the longest single return;
- every other madvise past 50 µs (an arena's MADV_HUGEPAGE as it is reserved) and the longest;
- the node's faults a second on those cpus and the process's minor faults;
- the TLB shootdowns those cpus took and sent a second, of any process;
- the partitions the node evicted for its memory, its eviction passes and its checks past its floor;
- the process's resident set at the window's end and its peak;
- the inserts a second, their p99 and p99.9, the merge polls past 100 µs and the longest by its own cpu;
- the process's cpu an insert;

then each side's verdict on O219's gates against the baseline (`d100` unless named): the burst gate, no burst past
500 µs in any round and the median of bursts past 100 µs at most a quarter of the baseline's; and, where the
baseline evicted (a run at a node memory), the eviction gate, the partitions evicted for memory at most 5% above the
baseline's at the medians and no check past the node's floor in a side whose baseline had none. Last, each run whose
environment, mimalloc's printed options or its version do not match its side.
"""

import json
import pathlib
import re
import statistics
import sys


def expected(side):
    """The settings a side was meant to run with, as mimalloc prints its options, beside the collection every side
    sets; None for a side this harness does not know"""
    # a side run by inproc.sh's other build (`x` before a side's name, ALT_BIN) takes the settings of the side it names
    if side.startswith("x"):
        return expected(side[1:])
    if side == "d100":
        return {"purge_delay": 100, "purge_budget": 0}
    if side == "off":
        return {"purge_delay": -1}
    found = re.fullmatch(r"b(\d+)(?:s(\d+))?", side)
    if found:
        return {"purge_delay": 100, "purge_budget": int(found.group(1)),
                "purge_budget_share": int(found.group(2) or 25)}
    return None


def order(side):
    """Where a side is shown: today's first, the floor next, then the budgets from the largest, each side run by the
    other build just after the side it names"""
    if side.startswith("x"):
        return order(side[1:]) + (1,)
    if side == "d100":
        return (0, 0, 0)
    if side == "off":
        return (1, 0, 0)
    found = re.fullmatch(r"b(\d+)(?:s(\d+))?", side)
    if found:
        return (2, -int(found.group(1)), -int(found.group(2) or 25))
    return (3, 0, 0)


def spread(values):
    """A figure's median and range as text, and its median"""
    values = sorted(values)
    median = statistics.median(values)
    # whole numbers past a thousand, four figures below
    shown = (lambda value: f"{value:,.0f}") if abs(median) >= 1000 else (lambda value: f"{value:,.4g}")
    return f"{shown(median)} [{shown(values[0])}, {shown(values[-1])}]", median


def cut(trace, start_ms, end_ms):
    """A trace's figures inside a window: its bursts and other madvises by their end, its seconds by the second
    they close"""
    bursts, others, seconds = [], [], []
    for line in trace.read_text(errors="replace").splitlines():
        fields = line.split()
        if not fields:
            continue
        if fields[0] == "b" and len(fields) == 8:
            # b <at> <span> <busy> <cpu> <calls> <bytes> <kind>
            if start_ms <= int(fields[1]) <= end_ms:
                bursts.append({"span": int(fields[2]), "busy": int(fields[3]), "cpu": int(fields[4]),
                               "calls": int(fields[5]), "bytes": int(fields[6]), "kind": fields[7]})
        elif fields[0] == "o" and len(fields) == 6:
            # o <at> <us> <cpu> <behaviour> <bytes>
            if start_ms <= int(fields[1]) <= end_ms:
                others.append({"us": int(fields[2]), "behaviour": int(fields[4]), "bytes": int(fields[5])})
        elif len(fields) >= 3 and fields[2] == "B":
            # <unix second> <at> B n over100 over500 max R n bytes sum max O n max T taken sent Q faults
            at = int(fields[1])
            # a second wholly inside the window
            if start_ms + 1000 <= at <= end_ms:
                figures = {}
                index = 2
                while index < len(fields):
                    kind = fields[index]
                    width = {"B": 4, "R": 4, "O": 2, "T": 2, "Q": 1}[kind]
                    figures[kind] = [int(value) for value in fields[index + 1:index + 1 + width]]
                    index += 1 + width
                seconds.append(figures)
    return bursts, others, seconds


def options(text):
    """The options mimalloc printed at its start, by name"""
    found = {}
    for name, value in re.findall(r"option '([a-z_]+)': (-?\d+)", text):
        found.setdefault(name, int(value))
    return found


def one_run(path):
    """A run's figures, read from its files, and what did not match its side"""
    side, round_ = path.name[: -len(".jsonl")].rsplit("-r", 1)
    lines = [line for line in path.read_text().splitlines() if line.strip()]
    if not lines:
        return None, [f"{path.name}: no run line"]
    run = json.loads(lines[0])
    start_ms, end_ms = (ns // 1_000_000 for ns in run["window_mono_ns"])
    trace = path.with_suffix(".trace")
    bursts, others, seconds = cut(trace, start_ms, end_ms) if trace.exists() else ([], [], [])
    long_bursts = [burst for burst in bursts if burst["span"] > 100]
    longest = max(bursts, key=lambda burst: burst["span"]) if bursts else None
    secs = max(len(seconds), 1)
    total = lambda kind, at: sum(second[kind][at] for second in seconds if kind in second)
    figures = {
        "bursts past 100 µs a run": len(long_bursts),
        "bursts past 500 µs a run": sum(1 for burst in bursts if burst["span"] > 500),
        "longest burst, µs": longest["span"] if longest else 0,
        "its returns": longest["calls"] if longest else 0,
        "its MiB": longest["bytes"] / 2**20 if longest else 0,
        "cpus a burst past 100 µs held": len({burst["cpu"] for burst in long_bursts}),
        "returns a second": total("R", 0) / secs,
        "MiB returned a second": total("R", 1) / 2**20 / secs,
        "longest single return, µs": max((second["R"][3] for second in seconds), default=0),
        "other madvises past 50 µs a run": len(others),
        "longest other madvise, µs": max((other["us"] for other in others), default=0),
        "node's faults a second, traced cpus": total("Q", 0) / secs,
        "process's minor faults a second": run["minor_faults_per_sec"],
        "TLB shootdowns taken a second": total("T", 0) / secs,
        "TLB shootdowns sent a second": total("T", 1) / secs,
        "partitions evicted for memory a run": sum(run.get("evictions", {}).get(name, 0)
                                                   for name in ("budget_partitions", "resident_partitions", "floor_partitions")),
        "eviction passes a run": sum(run.get("evictions", {}).get(name, 0)
                                     for name in ("budget_passes", "resident_passes", "floor_passes")),
        "checks past the floor a run": run.get("evictions", {}).get("floor_checks", 0),
        "resident at the window's end, MiB": run["resident_mib_end"],
        "resident at its peak, MiB": run["resident_mib_peak"],
        "inserts a second": run["insert_per_sec"],
        "insert p99, ms": run["insert_p99_us"] / 1000,
        "insert p99.9, ms": run["insert_p999_us"] / 1000,
        "merge polls past 100 µs": run["polls_past_100us"],
        "longest merge poll by its cpu, µs": run["poll_longest_cpu_ns"] / 1000,
        "longest merge poll by the wall, µs": run["poll_longest_wall_ns"] / 1000,
        "cpu an insert, µs": run["cpu_us_per_insert"],
        "seconds traced": len(seconds),
    }
    # what the run was started with and what mimalloc took, against its side
    problems = []
    wanted = expected(side)
    if wanted is None:
        problems.append(f"{path.name}: no such side")
        wanted = {}
    wanted = dict(wanted, generic_collect=1000000)
    took = options(path.with_suffix(".txt").read_text(errors="replace")) if path.with_suffix(".txt").exists() else {}
    for name, value in wanted.items():
        if took.get(name) != value:
            problems.append(f"{path.name}: mimalloc's {name} was {took.get(name)}, not {value}")
    # the mimalloc the run linked, as it printed itself: v2, the fork's
    text = path.with_suffix(".txt").read_text(errors="replace") if path.with_suffix(".txt").exists() else ""
    version = re.search(r"mimalloc: v(\d+)\.(\d+)\.(\d+)", text)
    major = version.group(1) if version else None
    if major != "2":
        problems.append(f"{path.name}: mimalloc printed version {version.group(0) if version else None}")
    if not seconds:
        problems.append(f"{path.name}: no traced second inside its window")
    return {"side": side, "round": int(round_), "figures": figures}, problems


def main():
    if len(sys.argv) not in (2, 3):
        sys.exit(__doc__)
    runs_dir = pathlib.Path(sys.argv[1])
    baseline = sys.argv[2] if len(sys.argv) == 3 else "d100"
    runs, problems = [], []
    for path in sorted(runs_dir.glob("*-r*.jsonl")):
        run, found = one_run(path)
        problems.extend(found)
        if run:
            runs.append(run)
    sides = sorted({run["side"] for run in runs}, key=lambda side: (order(side), side))
    by_side = {side: [run["figures"] for run in runs if run["side"] == side] for side in sides}
    names = list(runs[0]["figures"]) if runs else []
    print(f"# O219's purge budget in process: {runs_dir.name}\n")
    print(f"Medians and ranges over each side's runs ({', '.join(f'{side} {len(by_side[side])}' for side in sides)}).\n")
    # a table a few sides wide, so it reads in a terminal
    for at in range(0, len(sides), 5):
        shown = sides[at:at + 5]
        print("| Figure | " + " | ".join(shown) + " |")
        print("| --- | " + " | ".join("---:" for _ in shown) + " |")
        for name in names:
            cells = [spread([figures[name] for figures in by_side[side]])[0] for side in shown]
            print(f"| {name} | " + " | ".join(cells) + " |")
        print()
    # the burst gate, each side against the baseline
    if baseline in by_side:
        base = statistics.median(figures["bursts past 100 µs a run"] for figures in by_side[baseline])
        print(f"## The burst gate against `{baseline}` ({base:g} bursts past 100 µs a run at the median)\n")
        print("| Side | Longest burst in any round, µs | Bursts past 100 µs, median | Over the baseline's | Met |")
        print("| --- | ---: | ---: | ---: | --- |")
        for side in sides:
            longest = max(figures["longest burst, µs"] for figures in by_side[side])
            past = statistics.median(figures["bursts past 100 µs a run"] for figures in by_side[side])
            ratio = past / base if base else float("nan")
            met = "yes" if longest < 500 and past <= base / 4 else "no"
            print(f"| {side} | {longest:,} | {past:g} | {ratio:.3f} | {met} |")
        print()
    # the eviction gate, each side against the baseline, where the baseline evicted
    if baseline in by_side and any(figures["partitions evicted for memory a run"] for figures in by_side[baseline]):
        base_evicted = statistics.median(figures["partitions evicted for memory a run"] for figures in by_side[baseline])
        base_floor = [figures["checks past the floor a run"] for figures in by_side[baseline]]
        print(f"## The eviction gate against `{baseline}` ({base_evicted:,.0f} partitions evicted for memory a run at the median)\n")
        print("| Side | Partitions evicted, median | Over the baseline's | Checks past the floor, most in a run | Met |")
        print("| --- | ---: | ---: | ---: | --- |")
        for side in sides:
            evicted = statistics.median(figures["partitions evicted for memory a run"] for figures in by_side[side])
            floor = [figures["checks past the floor a run"] for figures in by_side[side]]
            ratio = evicted / base_evicted if base_evicted else float("nan")
            floor_met = (max(floor) == 0) if max(base_floor) == 0 else (statistics.median(floor) <= statistics.median(base_floor))
            met = "yes" if ratio <= 1.05 and floor_met else "no"
            print(f"| {side} | {evicted:,.0f} | {ratio:.3f} | {max(floor):,} | {met} |")
        print()
    print("## Runs that did not match their side\n")
    print("\n".join(f"- {problem}" for problem in problems) if problems else "None: every run took its side's settings.")


if __name__ == "__main__":
    main()
