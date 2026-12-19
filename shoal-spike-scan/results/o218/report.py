#!/usr/bin/env python3
"""O218's report: a merge's long polls and the host's memory a side at a time, from inproc.sh's runs.

    python3 -I shoal-spike-scan/results/o218/report.py <inproc directory> <name>

Reads <name>/<n>-<side>.jsonl, a process each, one line a run of what_a_merge_holds (shoal/tests/merge_holds.rs),
each carrying its merge polls' figures, every poll past 1 ms of its own cpu whole (long_polls_each) and, since O218,
what the host's memory did around it: /proc/vmstat's counters moved across its warmup and its window, the host's free
2 MiB blocks and the process's huge pages. Where the process was traced it reads <n>-<side>.trace too:
o218-polls.bt's P lines, a poll past 1 ms of wall each with what the kernel did inside it and its start, and its
stacks, the kernel's stack sampled every 200 µs in each poll open past 1 ms, keyed by its thread and start. Each kept
poll is joined to its P line as O215's trace-report.py joins it (its functions imported from it), named by what held
it as that report names it, and joined to its stacks by the P line's thread and start.

A side's runs are split into each process's first, whose heap starts cold, and the runs after it.
"""

import collections
import importlib.util
import itertools
import json
import pathlib
import re
import statistics
import sys

# O215's join, shares, cause and spread, imported from its report beside this one
HERE = pathlib.Path(__file__).resolve().parent
SPEC = importlib.util.spec_from_file_location("o215_trace_report", HERE.parent / "o215" / "trace-report.py")
O215 = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(O215)

# a P line's fields: O215's, then the poll's start in µs
FIELDS = O215.FIELDS + ["began_us"]

# the sides in the order the tables give them, the first the one the others are read against
SIDES = ["huge", "small", "defer"]

# a stack's entry opens with its thread and start and closes with its samples
STACK_HEAD = re.compile(r"^@stacks\[(\d+), (\d+), $")
STACK_TAIL = re.compile(r"^\]: (\d+)$")

# what a stack sample was doing, by the first of these frames it holds, checked in order
CLASSES = [
    ("compaction", {"try_to_compact_pages", "compact_zone", "compact_zone_order"}),
    ("direct reclaim", {"try_to_free_pages", "do_try_to_free_pages", "shrink_node"}),
    ("zeroing a page", {"clear_page_erms", "clear_page_rep", "clear_page_orig", "kernel_init_pages",
                        "folio_zero_user", "clear_huge_page"}),
    ("a huge-page fault, the rest", {"do_huge_pmd_anonymous_page", "__do_huge_pmd_anonymous_page"}),
    ("another fault", {"handle_mm_fault"}),
]

# the vmstat counters the run tables give, by their short names
COUNTERS = [("stalls", "compact_stall"), ("fails", "compact_fail"), ("kcompactd", "compact_daemon_wake"),
            ("thp", "thp_fault_alloc"), ("fallback", "thp_fault_fallback"), ("swap out", "pswpout")]


def processes(folder):
    """Every process of a name, in its order: its number, its side, its runs and its trace's path where traced"""
    found = []
    for path in sorted(folder.glob("*.jsonl"), key=lambda path: int(path.stem.split("-", 1)[0])):
        at, side = path.stem.split("-", 1)
        runs = [json.loads(line) for line in path.read_text().splitlines() if line.strip()]
        trace = path.with_suffix(".trace")
        found.append((int(at), side, runs, trace if trace.exists() else None))
    return found


def traced(path):
    """A trace's P lines by thread, sorted by their end, its S lines, and its stacks by thread and start"""
    by_tid = collections.defaultdict(list)
    seconds = []
    stacks = collections.defaultdict(list)
    current = None
    for line in path.read_text().splitlines():
        # inside a stack's entry: a frame, without its offset, or its close with its samples
        if current is not None:
            tail = STACK_TAIL.match(line)
            if tail:
                stacks[(current[0], current[1])].append((current[2], int(tail.group(1))))
                current = None
            elif line.strip():
                current[2].append(re.sub(r"\+\d+$", "", line.strip()))
            continue
        head = STACK_HEAD.match(line)
        if head:
            current = (int(head.group(1)), int(head.group(2)), [])
            continue
        parts = line.split()
        if parts and parts[0] == "P" and len(parts) == len(FIELDS) + 1:
            poll = dict(zip(FIELDS, (int(part) for part in parts[1:])))
            by_tid[poll["tid"]].append(poll)
        elif parts and parts[0] == "S" and len(parts) == 8:
            seconds.append([int(part) for part in parts[1:]])
    for polls in by_tid.values():
        polls.sort(key=lambda poll: poll["end_us"])
    return by_tid, seconds, stacks


def classed(frames):
    """What a stack sample was doing: the first class whose frames it holds, the user's own where it holds none"""
    if not frames:
        return "user space"
    held = set(frames)
    for name, names in CLASSES:
        if held & names:
            return name
    return "other kernel"


def compaction_step(frames):
    """The frame compaction called that a sample was under: the one below compact_zone, or its leaf"""
    if "compact_zone" in frames:
        at = frames.index("compact_zone")
        return frames[at - 1] if at > 0 else "compact_zone"
    return frames[0]


def leaf(frames):
    """A sample's leaf, with its caller where the leaf is a spin lock's, taken, spun on or released with interrupts
    back on (where a sample taken with them off lands), so the lock is named"""
    if not frames:
        return "user space"
    if "spin" in frames[0] and len(frames) > 1:
        return f"{frames[0]} in {frames[1]}"
    return frames[0]


def number(value):
    """A figure as text: whole with separators from a thousand, else four figures"""
    return f"{value:,.0f}" if abs(value) >= 1000 else f"{value:.4g}"


def spread(values):
    """A figure's median and range as text"""
    if not values:
        return "-"
    values = sorted(values)
    return f"{number(statistics.median(values))} [{number(values[0])}, {number(values[-1])}]"


def merged(samples):
    """Stack samples with the same frames, which differed only by their offsets, counted together"""
    counts = collections.Counter()
    for frames, count in samples:
        counts[tuple(frames)] += count
    return [(list(frames), count) for frames, count in counts.items()]


def median(values):
    """A figure's median, none for none"""
    return statistics.median(values) if values else None


def disjoint(left, right):
    """Whether two figures' ranges are apart"""
    return bool(left and right) and (max(left) < min(right) or max(right) < min(left))


def figures(run):
    """A run's figures as the tables give them, by name"""
    window = run.get("vmstat_window", {})
    blocks = run.get("free_2mib_blocks", [0, 0, 0])
    named = {
        "merge polls past 1 ms": run["polls_past_1ms"],
        "merge polls past 10 ms": run["polls_past_10ms"],
        "longest merge poll, ms": run["poll_longest_cpu_ns"] / 1e6,
        "inserts a second": run["insert_per_sec"],
        "insert p99, ms": run["insert_p99_us"] / 1000,
        "insert p99.9, ms": run["insert_p999_us"] / 1000,
        "insert max, ms": run["insert_max_us"] / 1000,
        "cpu an insert, µs": run["cpu_us_per_insert"],
        "huge pages at the end, MiB": run.get("anon_huge_mib_end", 0),
        "resident at the end, MiB": run["resident_mib_end"],
        "free 2 MiB blocks at the window's start": blocks[1],
        "free 2 MiB blocks at its end": blocks[2],
    }
    for short, name in COUNTERS:
        named[f"window's {name}"] = window.get(name, 0)
    named["window's direct reclaim stalls"] = window.get("allocstall_normal", 0) + window.get("allocstall_movable", 0)
    return named


def ab(found):
    """Every run's line, then each side's figures over its processes' first runs and over the runs after"""
    print("## Every run\n")
    print("| Process | Side | Run | Merge polls past 1 ms | Past 10 ms | Longest, ms | Inserts a second | p99.9, ms | "
          "Max, ms | Compaction stalls | Fails | kcompactd wakes | THP faults | Fallbacks | Reclaim stalls | "
          "Swap out | Free 2 MiB blocks | Huge pages, MiB | defrag |")
    print("| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | "
          "---: | --- | ---: | --- |")
    for at, side, runs, _ in found:
        for run in runs:
            named = figures(run)
            blocks = run.get("free_2mib_blocks", [0, 0, 0])
            print(f"| {at} | {side} | {run['round']} | {named['merge polls past 1 ms']} | "
                  f"{named['merge polls past 10 ms']} | {named['longest merge poll, ms']:.1f} | "
                  f"{named['inserts a second']:,.0f} | {named['insert p99.9, ms']:.2f} | {named['insert max, ms']:.1f} | "
                  + " | ".join(str(named[f"window's {name}"]) for _, name in COUNTERS[:5])
                  + f" | {named["window's direct reclaim stalls"]} | {named["window's pswpout"]} | "
                  f"{blocks[0]}, {blocks[1]}, {blocks[2]} | {named['huge pages at the end, MiB']:.0f} | "
                  f"{run.get('thp_defrag', '-')} |")
    print()
    sides = [side for side in SIDES if any(found_side == side for _, found_side, _, _ in found)]
    for title, chosen in [("Each process's first run, its heap cold", lambda run: run["round"] == 1),
                          ("The runs after it", lambda run: run["round"] > 1)]:
        by_side = {side: [figures(run) for _, found_side, runs, _ in found if found_side == side
                          for run in runs if chosen(run)] for side in sides}
        if not any(by_side.values()):
            continue
        print(f"## {title}\n")
        print(f"Medians and ranges over {', '.join(f'{len(by_side[side])} {side}' for side in sides)} runs; each side "
              f"against {sides[0]}, and whether the ranges are apart.\n")
        print("| Figure | " + " | ".join(sides) + " | " + " | ".join(f"{side} / {sides[0]}" for side in sides[1:]) + " |")
        print("| --- | " + " | ".join("---:" for _ in sides) + " | " + " | ".join("---:" for _ in sides[1:]) + " |")
        for name in figures(found[0][2][0]):
            values = {side: [named[name] for named in by_side[side]] for side in sides}
            base = median(values[sides[0]])
            ratios = []
            for side in sides[1:]:
                other = median(values[side])
                ratio = f"{other / base:.3f}" if base and other is not None else "-"
                ratios.append(f"{ratio}, {'apart' if disjoint(values[sides[0]], values[side]) else 'no'}")
            print(f"| {name} | " + " | ".join(spread(values[side]) for side in sides) + " | " + " | ".join(ratios) + " |")
        print()


def attribution(found):
    """Each traced process's long merge polls joined to what the kernel did inside them and to their stacks"""
    rows = []
    print("## The traced runs\n")
    print("| Process | Side | Run | Merge polls past 1 ms | Kept whole, a merge's | Joined | With stacks | "
          "Huge-page faults | Compactions | Reclaims | Collections |")
    print("| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |")
    for at, side, runs, trace in found:
        if trace is None:
            continue
        by_tid, seconds, stacks = traced(trace)
        used = set()
        for run in runs:
            window = [ns // 1_000_000 for ns in run["window_mono_ns"]]
            inside = [second for second in seconds if window[0] < second[0] <= window[1] + 1]
            merges = [poll for poll in run.get("long_polls_each", []) if poll["merge"]]
            joined = 0
            sampled = 0
            for poll in merges:
                line = O215.join(poll, by_tid, used)
                if line is None:
                    continue
                joined += 1
                split, own = O215.shares(poll, line)
                samples = stacks.get((line["tid"], line["began_us"]), [])
                sampled += 1 if samples else 0
                rows.append((at, side, run, poll, line, split, own, O215.cause(poll, split, own), samples))
            print(f"| {at} | {side} | {run['round']} | {run['polls_past_1ms']} | {len(merges)} | {joined} | {sampled} | "
                  f"{sum(second[3] for second in inside)} | {sum(second[4] for second in inside)} | "
                  f"{sum(second[5] for second in inside)} | {sum(second[6] for second in inside)} |")
    print()
    if not rows:
        return
    for side in SIDES:
        picked = [row for row in rows if row[1] == side]
        if not picked:
            continue
        print(f"## {side}: what held its merge polls past 1 ms\n")
        print("| Runs | Cause | Polls | Longest cpu, µs | Its share of their cpu | Compaction, µs | Reclaim, µs |")
        print("| --- | --- | ---: | ---: | ---: | ---: | ---: |")
        for title, chosen in [("first", lambda run: run["round"] == 1), ("after", lambda run: run["round"] > 1)]:
            causes = collections.defaultdict(list)
            for row in picked:
                if chosen(row[2]):
                    causes[row[7]].append(row)
            for named, held in sorted(causes.items(), key=lambda item: -len(item[1])):
                cpu = sum(row[3]["cpu_ns"] / 1000 for row in held)
                share = sum(sum(row[5][part] for part in named.split(" and ") if part in row[5]) for row in held)
                if named.startswith("own work"):
                    share = sum(row[6] for row in held)
                print(f"| {title} | {named} | {len(held)} | {max(row[3]['cpu_ns'] // 1000 for row in held):,} | "
                      f"{share / cpu:.0%} | {sum(row[4]['compact_us'] for row in held):,} | "
                      f"{sum(row[4]['reclaim_us'] for row in held):,} |")
        print()
        # every stack sample of its long merge polls, by what it was doing
        samples = merged([(frames, count) for row in picked for frames, count in row[8]])
        total = sum(count for _, count in samples) or 1
        print(f"Its long merge polls' {total:,} stack samples, past each poll's first millisecond, by what they were "
              f"doing:\n")
        print("| Doing | Samples | Share |")
        print("| --- | ---: | ---: |")
        by_class = collections.Counter()
        for frames, count in samples:
            by_class[classed(frames)] += count
        for name, count in by_class.most_common():
            print(f"| {name} | {count:,} | {count / total:.1%} |")
        print()
        compacting = [(frames, count) for frames, count in samples if classed(frames) == "compaction"]
        if compacting:
            inside = sum(count for _, count in compacting)
            print(f"Of them, compaction's {inside:,} by the step compaction was in, and by their leaf:\n")
            print("| Step | Samples | Share | | Leaf | Samples | Share |")
            print("| --- | ---: | ---: | --- | --- | ---: | ---: |")
            steps = collections.Counter()
            leaves = collections.Counter()
            for frames, count in compacting:
                steps[compaction_step(frames)] += count
                leaves[leaf(frames)] += count
            for by_step, by_leaf in itertools.zip_longest(steps.most_common(12), leaves.most_common(12)):
                left = f"{by_step[0]} | {by_step[1]:,} | {by_step[1] / inside:.1%}" if by_step else " | | "
                right = f"{by_leaf[0]} | {by_leaf[1]:,} | {by_leaf[1] / inside:.1%}" if by_leaf else " | | "
                print(f"| {left} | | {right} |")
            print()
            # what migration moved: the page cache's folios, the anonymous memory's, or migration's own work
            moved = collections.Counter()
            for frames, count in compacting:
                if "migrate_pages" not in frames:
                    continue
                if "filemap_migrate_folio" in frames or "btrfs_migrate_folio" in frames:
                    moved["the page cache's folios"] += count
                elif "migrate_folio" in frames:
                    moved["anonymous folios"] += count
                else:
                    moved["migration's own (isolating, unmapping, finding free pages)"] += count
            if moved:
                print("Of migration's samples, by what it moved: "
                      + ", ".join(f"{name} {count:,}" for name, count in moved.most_common()) + ".\n")
        zeroing = [(frames, count) for frames, count in samples if classed(frames) == "zeroing a page"]
        if zeroing:
            leaves = collections.Counter()
            for frames, count in zeroing:
                leaves[frames[0]] += count
            print("Zeroing's samples by their leaf: "
                  + ", ".join(f"{name} {count:,}" for name, count in leaves.most_common(6)) + ".\n")
        # the longest of its long merge polls, its stacks whole, the most seen first
        longest = max(picked, key=lambda row: row[3]["cpu_ns"])
        at, _, run, poll, line, split, own, named, stacks = longest
        print(f"Its longest merge poll: process {at}, run {run['round']}, {poll['cpu_ns'] / 1e6:.1f} ms of cpu in "
              f"{', '.join(poll['phases'])}, held by {named}: {line['thps']} huge-page faults of {line['thp_us']:,} µs, "
              f"{line['compact_us']:,} µs of compaction and {line['reclaim_us']:,} µs of reclaim. Its "
              f"{sum(count for _, count in stacks):,} samples' commonest stacks, leaf first:\n")
        for frames, count in sorted(merged(stacks), key=lambda item: -item[1])[:3]:
            print(f"- {count} samples: " + (" ← ".join(frames) if frames else "user space"))
        print()


def main():
    """The tables, as markdown on stdout"""
    folder, name = pathlib.Path(sys.argv[1]), sys.argv[2]
    found = processes(folder / name)
    runs = sum(len(runs) for _, _, runs, _ in found)
    print(f"# O218's {name}: a merge's long polls and the host's memory, a side at a time\n")
    print(f"{len(found)} processes, {runs} runs, from `{folder.name}/{name}/`.\n")
    ab(found)
    attribution(found)


if __name__ == "__main__":
    main()
