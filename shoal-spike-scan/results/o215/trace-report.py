#!/usr/bin/env python3
"""O215's attribution: what held each of a merge's polls past 1 ms of its own cpu, from inproc.sh's traced runs.

    python3 -I shoal-spike-scan/results/o215/trace-report.py <inproc directory> <name>

Reads <name>.jsonl, one line a run of what_a_merge_holds (shoal/tests/merge_holds.rs), each carrying every poll past
1 ms of its own cpu whole (long_polls_each: its end on the monotonic clock, its thread, its phases, its cpu and its
longest item's steps), and <name>.trace, o215-polls.bt's lines: a P line for each poll past 1 ms of wall with what
the kernel did inside it, its end in µs of the same clock. Each poll is joined to the P line of its thread that ended
within 200 µs before the poll's record was read.

A joined poll's cpu is split into shares: huge-page faults (do_huge_pmd_anonymous_page, compaction inside them
among it), other faults, madvise and munmap (mimalloc's returns), other system calls, interrupts, softirqs (all on
the thread's clock, since europa's kernel has no irq time accounting), mimalloc's heap collection (whatever ran inside
it), and the rest, its own work in user space. A poll is named by the smallest set of the kernel's and the
collection's shares, taken largest first, without which it would have ended within 1 ms; a poll whose own work alone
passes 1 ms is its own work, named by the steps its longest item ran between.
"""

import bisect
import collections
import json
import pathlib
import statistics
import sys

# a P line's fields, in o215-polls.bt's order
FIELDS = [
    "end_us", "tid", "cpu", "wall", "off", "hard", "irqs", "soft", "top_vec", "top_vec_us", "faults", "fault_us",
    "thps", "thp_us", "compact_us", "reclaim_us", "madvs", "madv_us", "sys_us", "top_sys", "top_sys_us", "collects",
    "collect_us",
]

# the shares a poll's cpu is split into, as the tables name them
SHARES = ["huge-page faults", "other faults", "madvise and munmap", "other system calls", "interrupts", "softirqs",
          "collection"]

# softirq vectors by number, and the system calls a merge's poll may make by number (x86_64)
VECTORS = {0: "HI", 1: "TIMER", 2: "NET_TX", 3: "NET_RX", 4: "BLOCK", 5: "IRQ_POLL", 6: "TASKLET", 7: "SCHED",
           8: "HRTIMER", 9: "RCU"}
SYSCALLS = {0: "read", 1: "write", 3: "close", 9: "mmap", 10: "mprotect", 12: "brk", 17: "pread64", 18: "pwrite64",
            74: "fsync", 75: "fdatasync", 87: "unlink", 257: "openat", 262: "newfstatat", 426: "io_uring_enter"}


def traced(path):
    """Every P line of a trace, by thread, sorted by its end, and the S lines"""
    by_tid = collections.defaultdict(list)
    seconds = []
    for line in path.read_text().splitlines():
        parts = line.split()
        if parts and parts[0] == "P" and len(parts) == len(FIELDS) + 1:
            poll = dict(zip(FIELDS, (int(part) for part in parts[1:])))
            by_tid[poll["tid"]].append(poll)
        elif parts and parts[0] == "S" and len(parts) == 8:
            seconds.append([int(part) for part in parts[1:]])
    for polls in by_tid.values():
        polls.sort(key=lambda poll: poll["end_us"])
    return by_tid, seconds


def join(poll, by_tid, used):
    """The P line of a poll's thread that ended within 200 µs before its record's end, if one did"""
    ends = by_tid.get(poll["tid"], [])
    end_us = poll["ended_mono_ns"] // 1000
    at = bisect.bisect_right([line["end_us"] for line in ends], end_us + 5) - 1
    while at >= 0 and end_us - ends[at]["end_us"] <= 200:
        if id(ends[at]) not in used:
            used.add(id(ends[at]))
            return ends[at]
        at -= 1
    return None


def shares(poll, line):
    """A joined poll's cpu split into its shares, in µs, and its own work, the rest"""
    cpu = poll["cpu_ns"] / 1000
    split = {
        "huge-page faults": line["thp_us"],
        "other faults": max(line["fault_us"] - line["thp_us"], 0),
        "madvise and munmap": line["madv_us"],
        "other system calls": line["sys_us"],
        "interrupts": line["hard"],
        "softirqs": line["soft"],
    }
    kernel = sum(split.values())
    # a collection's time holds whatever ran inside it, the kernel's among it, so only what the rest leaves is its own
    split["collection"] = min(line["collect_us"], max(cpu - kernel, 0))
    own = max(cpu - kernel - split["collection"], 0)
    return split, own


def cause(poll, split, own):
    """What held a poll: the smallest set of shares, largest first, without which it would have ended within 1 ms"""
    cpu = poll["cpu_ns"] / 1000
    if own > 1000:
        return "own work: " + poll["from"] + " to " + poll["to"]
    named = []
    for share, us in sorted(split.items(), key=lambda item: -item[1]):
        if cpu <= 1000:
            break
        named.append(share)
        cpu -= us
    return " and ".join(named) if named else "none past 1 ms"


def spread(values):
    """A figure's median and range as text"""
    if not values:
        return "-"
    values = sorted(values)
    return f"{statistics.median(values):,.4g} [{values[0]:,.4g}, {values[-1]:,.4g}]"


def main():
    """The tables, as markdown on stdout"""
    folder, name = pathlib.Path(sys.argv[1]), sys.argv[2]
    runs = [json.loads(line) for line in (folder / f"{name}.jsonl").read_text().splitlines() if line.strip()]
    by_tid, seconds = traced(folder / f"{name}.trace")
    used = set()
    rows = []
    print(f"# O215's attribution: {name}\n")
    print(f"{len(runs)} runs, {sum(len(polls) for polls in by_tid.values())} P lines.\n")
    print("## The runs\n")
    print("| Side | Depth | Round | Merge polls past 1 ms | Kept whole, a merge's | Joined | Dropped | Every job's kept, joined | Huge-page faults | Compactions | Reclaims | Collections |")
    print("| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |")
    for run in runs:
        window = [ns // 1_000_000 for ns in run["window_mono_ns"]]
        inside = [second for second in seconds if window[0] < second[0] <= window[1] + 1]
        merges = [poll for poll in run.get("long_polls_each", []) if poll["merge"]]
        joined_all = 0
        joined = 0
        for poll in run.get("long_polls_each", []):
            line = join(poll, by_tid, used)
            if line is None:
                continue
            joined_all += 1
            split, own = shares(poll, line)
            if poll["merge"]:
                joined += 1
                rows.append((run, poll, line, split, own, cause(poll, split, own)))
        print(f"| {run['side']} | {run['depth']} | {run['round']} | {run['polls_past_1ms']} | {len(merges)} | {joined} | "
              f"{run.get('long_polls_dropped', 0)} | {len(run.get('long_polls_each', []))}, {joined_all} | "
              f"{sum(second[3] for second in inside)} | {sum(second[4] for second in inside)} | "
              f"{sum(second[5] for second in inside)} | {sum(second[6] for second in inside)} |")
    print()
    # the causes, the session's first run apart from the rest
    for title, chosen in [("Round 1, the session's first", lambda run: run["round"] == 1 and run is runs[0]),
                          ("Every other run", lambda run: not (run["round"] == 1 and run is runs[0]))]:
        picked = [row for row in rows if chosen(row[0])]
        count = len({id(row[0]) for row in picked}) or 1
        print(f"## What held a merge's polls past 1 ms: {title.lower()}\n")
        print(f"{len(picked)} joined polls over {count} run(s).\n")
        print("| Cause | Polls | A run | Longest cpu, µs | Its share of their cpu |")
        print("| --- | ---: | ---: | ---: | ---: |")
        causes = collections.defaultdict(list)
        for row in picked:
            causes[row[5]].append(row)
        for named, held in sorted(causes.items(), key=lambda item: -len(item[1])):
            cpu = sum(row[1]["cpu_ns"] / 1000 for row in held)
            shared = sum((row[4] if named.startswith("own work") else sum(row[3][share] for share in SHARES if share in named)) for row in held)
            print(f"| {named} | {len(held)} | {len(held) / count:.3g} | {max(row[1]['cpu_ns'] for row in held) / 1000:,.0f} | "
                  f"{shared / cpu:.0%} |")
        print()
        print("Their cpu summed, by share (µs):\n")
        print("| " + " | ".join(SHARES + ["own work", "cpu"]) + " |")
        print("| " + " | ".join(["---:"] * (len(SHARES) + 2)) + " |")
        totals = [sum(row[3][share] for row in picked) for share in SHARES]
        own = sum(row[4] for row in picked)
        cpu = sum(row[1]["cpu_ns"] / 1000 for row in picked)
        print("| " + " | ".join(f"{value:,.0f}" for value in totals + [own, cpu]) + " |")
        print()
        print("By phase (a poll counted under each phase it ran in):\n")
        print("| Phase | Polls | Kernel's or collection's | Own work | Compaction, µs | Reclaim, µs | Top softirq |")
        print("| --- | ---: | ---: | ---: | ---: | ---: | --- |")
        phases = collections.defaultdict(list)
        for row in picked:
            for phase in row[1]["phases"]:
                phases[phase].append(row)
        for phase, held in sorted(phases.items(), key=lambda item: -len(item[1])):
            own_held = sum(1 for row in held if row[5].startswith("own work"))
            vectors = collections.Counter(VECTORS.get(row[2]["top_vec"], str(row[2]["top_vec"])) for row in held if row[2]["soft"])
            top = ", ".join(f"{vector} {times}" for vector, times in vectors.most_common(2)) or "-"
            print(f"| {phase} | {len(held)} | {len(held) - own_held} | {own_held} | "
                  f"{sum(row[2]['compact_us'] for row in held):,} | {sum(row[2]['reclaim_us'] for row in held):,} | {top} |")
        print()
    # the ten longest whole
    print("## The ten longest merge polls past 1 ms, whole\n")
    print("| Round | Phases | cpu | wall | off | Items from, to | user, system (getrusage) | faults, µs | huge-page, µs | compaction | madvise, µs | syscalls, µs (top) | irq, softirq (top) | collection | Cause |")
    print("| ---: | --- | ---: | ---: | ---: | --- | --- | --- | --- | ---: | --- | --- | --- | --- | --- |")
    for run, poll, line, split, own, named in sorted(rows, key=lambda row: -row[1]["cpu_ns"])[:10]:
        print(f"| {run['round']} | {', '.join(poll['phases'])} | {poll['cpu_ns'] / 1000:,.0f} | {poll['wall_ns'] / 1000:,.0f} | "
              f"{line['off']} | {poll['from']} to {poll['to']} | {poll['user_us']}, {poll['system_us']} | "
              f"{line['faults']}, {line['fault_us']} | {line['thps']}, {line['thp_us']} | {line['compact_us']} | "
              f"{line['madvs']}, {line['madv_us']} | {line['sys_us']} ({SYSCALLS.get(line['top_sys'], line['top_sys'])} {line['top_sys_us']}) | "
              f"{line['hard']}, {line['soft']} ({VECTORS.get(line['top_vec'], line['top_vec'])} {line['top_vec_us']}) | "
              f"{line['collects']}, {line['collect_us']} | {named} |")
    print()
    # what joined nothing on either side
    loose = [line for polls in by_tid.values() for line in polls
             if id(line) not in used and line["wall"] - line["off"] > 1000]
    windows = [[ns // 1000 for ns in run["window_mono_ns"]] for run in runs]
    loose_in = [line for line in loose if any(start <= line["end_us"] <= end for start, end in windows)]
    print("## What joined nothing\n")
    print(f"- P lines past 1 ms of cpu (wall less time off its cpu) that no kept poll joined: {len(loose)}, "
          f"{len(loose_in)} of them inside a run's window.")
    unjoined = sum(len(run.get("long_polls_each", [])) for run in runs) - len(used)
    print(f"- Kept polls no P line joined: {unjoined}.")
    print(f"- Own work by the steps its item ran between: "
          f"{collections.Counter(row[5] for row in rows if row[5].startswith('own work')).most_common(8)}")


if __name__ == "__main__":
    main()
