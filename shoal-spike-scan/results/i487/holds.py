#!/usr/bin/env python3
"""Item 487's long index holds: what each ordered page's index hold past 100 us on its own cpu spent its time on.

The lab branch `i487-lab` prints each such hold as an `I487HOLD` line: its thread, its cpu, its start on the monotonic
clock, its wall and cpu, the keys and rows it counted, its wall split into parts (`begin`, `fill`, `merge`, `hand`,
`draw`, `serialize`, `body`, `pace`, `rest`), what it read (`maps`, `heads`, `copied`, `runs`, `page_reads`,
`page_hits`, `fills`, `ranges`), its allocator calls and those of 64 KiB or more (and, since the lab's second build, the first twelve by kind and
size: `a` an allocation, `z` a zeroed one, `f` a free, `r` a growth), and its faults and switches. Every
1,024 holds an `I487SUM` line sums every hold's parts, the baseline a long one is set beside. `i487-kernel.bt`'s lines,
when a run has them (`<run>.bt.txt`), are joined to each hold inside its interval: the hold's own thread's system calls,
and the hardirqs, softirqs and interrupt vectors on its cpu, each counted by its overlap with the hold.

A hold's verdict:
  - `interrupts`: hardirqs, softirqs and vectors on its cpu inside it come to half its time past 50 us, and 20 us;
  - `allocator`: its thread's madvise, munmap, mremap, brk and mmap calls do;
  - `syscall <name>`: another of its thread's system calls does;
  - `own <part>`: none does; the part that held it most.

    python3 -I holds.py <run output>... [--markdown]

A run's output is `what_an_index_step_costs`'s (`r<round>-<bin>-<alloc>-<log>.txt`, its holds named by the read
they came before) or a node's journal (`journalctl -o cat`), its holds named by its file.
"""

import re
import sys
from collections import Counter, defaultdict
from pathlib import Path

HOLD = re.compile(
    r"I487HOLD tid (\d+) cpu (-?\d+) began_ns (\d+) wall_ns (\d+) cpu_ns (\d+) keys (\d+) rows (\d+) placed (\d+) "
    r"minor (\d+) major (\d+) vol (\d+) invol (\d+) allocs (\d+) big (\d+) parts (\S+) counts (\S+)(?: alog (\S+))?"
)
SUM = re.compile(r"I487SUM cpu (-?\d+) holds (\d+) cpu_ns (\d+) keys (\d+) parts (\S+) counts (\S+)")
READ = re.compile(r"^(resident, round \d+|after a restart, round \d+): ")
PARTS = ("begin", "fill", "merge", "hand", "draw", "serialize", "body", "pace", "rest")
COUNTS = ("maps", "heads", "copied", "runs", "page_reads", "page_hits", "fills", "ranges")
SYSCALLS = {
    0: "read",
    1: "write",
    9: "mmap",
    11: "munmap",
    12: "brk",
    17: "pread64",
    18: "pwrite64",
    24: "sched_yield",
    25: "mremap",
    28: "madvise",
    98: "getrusage",
    202: "futex",
    228: "clock_gettime",
    230: "clock_nanosleep",
    426: "io_uring_enter",
}
ALLOCATOR = {"mmap", "munmap", "brk", "mremap", "madvise"}
SOFTIRQS = {0: "hi", 1: "timer", 2: "net-tx", 3: "net-rx", 4: "block", 5: "irq-poll", 6: "tasklet", 7: "sched", 8: "hrtimer", 9: "rcu"}
VECTORS = {"c": "call-function", "f": "call-function-single", "t": "local-timer", "r": "reschedule", "i": "irq-work"}


def named(text):
    """A `name=value,...` list as a dict of ints

    Arguments:
        text: the list
    """
    return {key: int(value) for key, value in (pair.split("=") for pair in text.split(","))}


def read_run(path):
    """A run's long holds, each named by the read it came before, and its summaries

    Arguments:
        path: the run's output
    """
    holds, sums, pending = [], [], []
    for line in Path(path).read_text(errors="replace").splitlines():
        found = HOLD.search(line)
        if found:
            fields = list(map(int, found.groups()[:14]))
            hold = dict(
                zip(
                    ("tid", "cpu", "began", "wall", "cpu_ns", "keys", "rows", "placed", "minor", "major", "vol", "invol", "allocs", "big"),
                    fields,
                )
            )
            hold["parts"] = named(found.group(15))
            hold["counts"] = named(found.group(16))
            hold["alog"] = found.group(17) or "-"
            hold["read"] = None
            pending.append(hold)
            holds.append(hold)
            continue
        found = SUM.search(line)
        if found:
            sums.append(
                {
                    "cpu": int(found.group(1)),
                    "holds": int(found.group(2)),
                    "cpu_ns": int(found.group(3)),
                    "keys": int(found.group(4)),
                    "parts": named(found.group(5)),
                    "counts": named(found.group(6)),
                }
            )
            continue
        found = READ.search(line)
        if found:
            for hold in pending:
                hold["read"] = found.group(1)
            pending = []
    for hold in pending:
        hold["read"] = Path(path).stem
    return holds, sums


def read_trace(path):
    """A trace's events: system calls by thread, and interrupts by cpu, each (start, end, kind)

    Arguments:
        path: the trace's lines
    """
    calls, interrupts = defaultdict(list), defaultdict(list)
    if not Path(path).exists():
        return None
    for line in Path(path).read_text(errors="replace").splitlines():
        parts = line.split()
        if not parts:
            continue
        try:
            if parts[0] == "s" and len(parts) >= 6:
                start, length, tid, number = int(parts[1]), int(parts[2]), int(parts[4]), int(parts[5])
                calls[tid].append((start, start + length, SYSCALLS.get(number, f"nr{number}")))
            elif parts[0] == "h":
                start, length, cpu = int(parts[1]), int(parts[2]), int(parts[3])
                interrupts[cpu].append((start, start + length, f"irq{parts[4]}"))
            elif parts[0] == "q":
                start, length, cpu = int(parts[1]), int(parts[2]), int(parts[3])
                interrupts[cpu].append((start, start + length, "softirq-" + SOFTIRQS.get(int(parts[4]), parts[4])))
            elif parts[0] == "v":
                start, length, cpu = int(parts[1]), int(parts[2]), int(parts[3])
                interrupts[cpu].append((start, start + length, VECTORS.get(parts[4], parts[4])))
        except ValueError:
            continue
    return calls, interrupts


def inside(events, began, ended):
    """Each kind's overlap with an interval, in ns

    Arguments:
        events: (start, end, kind) triples
        began: the interval's start
        ended: its end
    """
    overlap = Counter()
    for start, end, kind in events:
        if end <= began or start >= ended:
            continue
        overlap[kind] += min(end, ended) - max(start, began)
    return overlap


def judge(hold, calls, interrupts):
    """A hold's verdict, its system calls and its interrupts inside it

    Arguments:
        hold: the hold
        calls: its thread's system calls, or none without a trace
        interrupts: its cpu's interrupts, or none without a trace
    """
    began, ended = hold["began"], hold["began"] + hold["wall"]
    syscalls = inside(calls or [], began, ended)
    irqs = inside(interrupts or [], began, ended)
    # what the step's bound left of the hold, the time an outside cause must explain half of
    excess = max(hold["cpu_ns"] - 50_000, 0)
    interrupt_ns = sum(irqs.values())
    allocator_ns = sum(ns for name, ns in syscalls.items() if name in ALLOCATOR)
    other = max(((ns, name) for name, ns in syscalls.items() if name not in ALLOCATOR), default=(0, None))
    if interrupt_ns >= 20_000 and interrupt_ns * 2 >= excess:
        verdict = "interrupts"
    elif allocator_ns >= 20_000 and allocator_ns * 2 >= excess:
        verdict = "allocator"
    elif other[0] >= 20_000 and other[0] * 2 >= excess:
        verdict = f"syscall {other[1]}"
    else:
        verdict = "own " + max(PARTS, key=lambda part: hold["parts"].get(part, 0))
    return verdict, syscalls, irqs


def us(ns):
    """Nanoseconds as microseconds, one place

    Arguments:
        ns: the nanoseconds
    """
    return f"{ns / 1000:.1f}"


def top(counter, limit=3):
    """A counter's largest few, as `name us`

    Arguments:
        counter: the counter, in ns
        limit: how many
    """
    return ", ".join(f"{name} {us(ns)}" for name, ns in counter.most_common(limit) if ns >= 1000) or "-"


def main(argv):
    """Print every run's long holds and a summary of their verdicts

    Arguments:
        argv: the runs' outputs
    """
    runs = [arg for arg in argv if not arg.startswith("--")]
    verdicts = Counter()
    print("| Run | Read | cpu, us | wall, us | keys | rows | parts, us | counts | allocs (big): calls | faults, switches | syscalls, us | interrupts, us | verdict | baseline: merge ns a key, hold mean us |")
    print("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |")
    for run in runs:
        holds, sums = read_run(run)
        trace = read_trace(re.sub(r"\.txt$", ".bt.txt", run)) if run.endswith(".txt") else None
        calls, interrupts = trace if trace else ({}, {})
        # the run's baseline: what a key cost every hold's merge, and a hold's mean cpu
        merge = sum(entry["parts"].get("merge", 0) for entry in sums)
        keys = sum(entry["keys"] for entry in sums)
        held = sum(entry["holds"] for entry in sums)
        cpu = sum(entry["cpu_ns"] for entry in sums)
        baseline = f"{merge / keys:.0f}, {cpu / held / 1000:.1f}" if keys and held else "-"
        for hold in holds:
            verdict, syscalls, irqs = judge(hold, calls.get(hold["tid"]) if trace else None, interrupts.get(hold["cpu"]) if trace else None)
            verdicts[(Path(run).name, verdict)] += 1
            parts = " ".join(f"{part[:3]} {us(hold['parts'].get(part, 0))}" for part in PARTS if hold["parts"].get(part, 0) >= 1000)
            counts = " ".join(f"{name} {hold['counts'][name]}" for name in COUNTS if hold["counts"].get(name))
            print(
                f"| {Path(run).name} | {hold['read']} | {us(hold['cpu_ns'])} | {us(hold['wall'])} | {hold['keys']} | {hold['rows']} | {parts} | "
                f"{counts or '-'} | {hold['allocs']} ({hold['big']}): {hold['alog']} | {hold['minor']}+{hold['major']}, {hold['vol']}+{hold['invol']} | "
                f"{top(syscalls) if trace else 'no trace'} | {top(irqs) if trace else 'no trace'} | {verdict} | {baseline} |"
            )
    print()
    print("| Run | Verdict | Holds |")
    print("| --- | --- | --- |")
    for (run, verdict), count in sorted(verdicts.items()):
        print(f"| {run} | {verdict} | {count} |")


if __name__ == "__main__":
    main(sys.argv[1:])
