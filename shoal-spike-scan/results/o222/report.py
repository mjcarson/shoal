"""O222's attribution and before and after: what holds the one slow step of each hand-off on a member

Reads m23-lab.sh's CELL_ONLY side-rounds of `loop-profile` builds run with FAULTTRACE set
(docs/src/appendix/optimizations.md, O222). Each side-round's mem directory holds:

- `stats.json`: every member's loop profile each second, as o200-report.py reads it. A step of the loop's
  second inbox's hand-off is counted whole as `step:handoff`, and by what it did as `handoff:finish` (it sent
  a hand-off), `handoff:faulted` (it took a page fault and sent none) or `handoff:clean` (neither); its faults
  as `count:handoff-faults` and the 2 MiB regions of a list its pushes reached first as
  `count:handoff-regions`, each only when it took any;
- `steps-<host>.txt`: the member's `O222STEP` lines, each hand-off step that held its loop past 128 µs, a
  sweep's (`origin sweep`) or the second inbox's (`origin step`), with its thread, its start on the monotonic
  clock, its wall and own cpu, its faults and switches, the entries it visited, the lists it sized and how
  long that took, the regions it reached first, and whether it sent a hand-off;
- `faults-<host>.trace`: o222-faults.bt's lines, every huge page the node's threads faulted in (`H`), with
  its allocation's time, and every direct compaction (`C`) and reclaim (`R`), on the same clock;
- `hosts-mm.txt`: each host's buddyinfo and its THP and compaction counters as the trace began and ended.

For each side and member it prints the loop profile's hand-off kinds over the measured windows (each mean the
median of the side's rounds with their range, its top bucket and the steps past 128 and 256 µs over the
segments handed), then every slow step the trace saw joined to what the kernel did on its thread inside it,
with a verdict:

- `compaction` or `reclaim`: the thread's direct compactions or reclaims inside it come to at least 50 µs
  and a third of its wall;
- `huge fault`: its huge pages' faults do;
- otherwise its own work: `finish` if it sent a hand-off, `sizing` if it sized a list, else `walk`.

Then the huge pages the steps' threads faulted in over the trace, inside a step and not, and each host's free
2 MiB blocks (buddyinfo's Normal zone, order 9 and twice order 10) as each round's trace began and ended.

    python3 -I shoal-spike-scan/results/o222/report.py <captures or fetched cell directory>
"""

import gzip
import importlib.util
import os
import re
import statistics
import sys

# o200-report.py's readers, loaded from the directory above this one
SPEC = importlib.util.spec_from_file_location(
    "o200_report", os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "o200-report.py")
)
O200 = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(O200)

# the holds this report reads: a step whole, then by what it did; o200-report.py's windows reads its module's
# lists, so they are set to these
HOLDS = ["step:handoff", "handoff:finish", "handoff:faulted", "handoff:clean", "sweep:frames"]
COUNTS = ["count:handoff-frames", "count:handoff-faults", "count:handoff-regions"]
O200.HOLDS = HOLDS
O200.FRAMES = COUNTS

STEP = re.compile(
    r"O222STEP origin (\w+) tid (\d+) cpu (-?\d+) began_ns (\d+) wall_ns (\d+) cpu_ns (\d+) minor (\d+) major (\d+) "
    r"vol (\d+) invol (\d+) entries (\d+) sized (\d+) reserve_ns (\d+) regions (\d+) frames (\d+) finished (\d)"
)
STEP_FIELDS = (
    "origin", "tid", "cpu", "began_ns", "wall_ns", "cpu_ns", "minor", "major", "vol", "invol", "entries", "sized",
    "reserve_ns", "regions", "frames", "finished",
)
# a kernel cause is the verdict once its time inside a step is at least this, and a third of the step's wall
KERNEL_FLOOR_NS = 50_000


def opened(path):
    """A text file, or its gzipped copy where only that is there, or none

    Arguments:
        path: the file's path without `.gz`
    """
    # the plain file first, as the lab's captures hold it, then the fetched copy
    if os.path.exists(path):
        return open(path, encoding="utf-8", errors="replace")
    if os.path.exists(path + ".gz"):
        return gzip.open(path + ".gz", "rt", encoding="utf-8", errors="replace")
    return None


def steps_of(path):
    """Every slow hand-off step a member logged, each a dict of its fields

    Arguments:
        path: the member's steps file
    """
    steps = []
    handle = opened(path)
    if handle is None:
        return steps
    with handle:
        for line in handle:
            found = STEP.search(line)
            if not found:
                continue
            step = dict(zip(STEP_FIELDS, found.groups()))
            # every field but the origin is a number
            for key in STEP_FIELDS[1:]:
                step[key] = int(step[key])
            steps.append(step)
    return steps


def trace_of(path):
    """A member's kernel trace: its events by thread, and the span of monotonic time it covered

    Arguments:
        path: the member's faults trace
    """
    # tid -> [(kind, start, end, extra...)], and the first and last second's mark
    events, span = {}, [None, None]
    handle = opened(path)
    if handle is None:
        return None
    with handle:
        for line in handle:
            parts = line.split()
            if not parts:
                continue
            if parts[0] == "S" and len(parts) >= 2:
                at = int(parts[1])
                span[0] = at if span[0] is None else span[0]
                span[1] = at
            elif parts[0] in ("H", "C", "R") and len(parts) >= 5:
                start, length, tid = int(parts[1]), int(parts[2]), int(parts[4])
                extra = [int(value) for value in parts[5:]]
                events.setdefault(tid, []).append((parts[0], start, start + length, extra))
    return {"events": events, "span": span}


def overlap(a_start, a_end, b_start, b_end):
    """How long two intervals share, in nanoseconds

    Arguments:
        a_start: the first's start
        a_end: the first's end
        b_start: the second's start
        b_end: the second's end
    """
    return max(0, min(a_end, b_end) - max(a_start, b_start))


def joined(step, trace):
    """A slow step's kernel time on its thread inside it, by kind, and its verdict

    Arguments:
        step: the step
        trace: its member's trace
    """
    start, end = step["began_ns"], step["began_ns"] + step["wall_ns"]
    inside = {"H": 0, "C": 0, "R": 0}
    counts = {"H": 0, "C": 0, "R": 0}
    alloc = 0
    for kind, at, until, extra in trace["events"].get(step["tid"], []):
        shared = overlap(start, end, at, until)
        if shared:
            inside[kind] += shared
            counts[kind] += 1
            # a huge fault's allocation, the page found and zeroed
            if kind == "H" and extra:
                alloc += extra[0]
    floor = max(KERNEL_FLOOR_NS, step["wall_ns"] // 3)
    # compaction and reclaim run inside a fault, so they are judged first
    if inside["C"] >= floor:
        verdict = "compaction"
    elif inside["R"] >= floor:
        verdict = "reclaim"
    elif inside["H"] >= floor:
        verdict = "huge fault"
    elif step["finished"]:
        verdict = "finish"
    elif step["sized"]:
        verdict = "sizing"
    else:
        verdict = "walk"
    return {"inside": inside, "counts": counts, "alloc": alloc, "verdict": verdict}


def free_blocks(path):
    """Each host's free 2 MiB blocks as a round's trace began and ended

    Arguments:
        path: the round's hosts-mm.txt
    """
    # host -> {label: free 2 MiB blocks}
    out = {}
    handle = opened(path)
    if handle is None:
        return out
    host, label = None, None
    with handle:
        for line in handle:
            head = re.match(r"== (\S+) (\S+)", line)
            if head:
                host, label = head.group(1), head.group(2)
                continue
            zone = re.match(r"Node \d+, zone\s+Normal\s+(.*)", line)
            if zone and host:
                orders = [int(value) for value in zone.group(1).split()]
                if len(orders) >= 11:
                    out.setdefault(host, {})[label] = orders[9] + 2 * orders[10]
    return out


def rounds(root):
    """Every side-round's mem directory under a captures or fetched cell directory, by round and side

    Arguments:
        root: the directory
    """
    found = []
    for name in sorted(os.listdir(root)):
        match = re.match(r"cell-r(\d+)-([AB])-mem$", name)
        if match and os.path.isdir(os.path.join(root, name)):
            found.append((int(match.group(1)), match.group(2), os.path.join(root, name)))
    return found


def profile(root):
    """Each side and member's loop profile figures, by o200-report.py's reader over this report's kinds

    Arguments:
        root: the captures directory, whose `cell-*-cell` captures name the measured windows
    """
    # (side, host) -> one dict a round, every arm of a round together
    out = {}
    for (arm, host, side), figures in O200.windows(root).items():
        out.setdefault((side, host), []).extend(figures)
    return out


def print_profile(found):
    """Print the loop profile's hand-off kinds, side by side, member by member

    Arguments:
        found: the figures by side and member
    """
    print("## The hand-off's steps in the loop profile, over the measured windows\n")
    print("| side | member | kind | mean µs | top | steps | past 128 µs | past 256 µs |")
    print("| --- | --- | --- | --- | --- | --- | --- | --- |")
    for (side, host) in sorted(found):
        figures = found[(side, host)]
        for kind in HOLDS:
            mean = O200.side(figures, kind)
            if mean is None:
                continue
            top = O200.highest(figures, kind + " top")
            print(
                "| %s | %s | %s | %s | %s | %d | %d | %d |"
                % (
                    side,
                    host,
                    kind,
                    O200.shown(mean),
                    "-" if top is None else "%d µs" % top,
                    O200.total(figures, kind + " count"),
                    O200.total(figures, kind + " past 128"),
                    O200.total(figures, kind + " past 256"),
                )
            )
    print()
    print("| side | member | segments handed | frames | steps that faulted | their faults | steps that reached a region first | regions |")
    print("| --- | --- | --- | --- | --- | --- | --- | --- |")
    for (side, host) in sorted(found):
        figures = found[(side, host)]
        print(
            "| %s | %s | %d | %d | %d | %d | %d | %d |"
            % (
                side,
                host,
                O200.total(figures, "count:handoff-frames segments"),
                O200.total(figures, "count:handoff-frames"),
                O200.total(figures, "count:handoff-faults segments"),
                O200.total(figures, "count:handoff-faults"),
                O200.total(figures, "count:handoff-regions segments"),
                O200.total(figures, "count:handoff-regions"),
            )
        )
    print()


def main(root):
    """Print the loop profile's figures, every slow step joined to its kernel trace, and the hosts' huge pages

    Arguments:
        root: the captures directory, or a fetched cell directory
    """
    # the loop profile, where the captures name their windows
    if any(name.endswith("-cell") for name in os.listdir(root)):
        print_profile(profile(root))
    verdicts = {}
    print("## Every slow step a trace saw, joined to its thread's kernel time inside it\n")
    print(
        "| round | member | origin | wall µs | own cpu µs | minor | regions | sized | finished | huge faults inside "
        "| their µs | allocation µs | compaction µs | reclaim µs | verdict |"
    )
    print("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |")
    faults_rows, blocks_rows = [], []
    for round_, side, mem in rounds(root):
        for host in ("europa", "titan", "hyperion"):
            trace = trace_of(os.path.join(mem, "faults-%s.trace" % host))
            steps = steps_of(os.path.join(mem, "steps-%s.txt" % host))
            if trace is None:
                continue
            lo, hi = trace["span"]
            traced = [step for step in steps if lo is not None and lo <= step["began_ns"] <= hi]
            # the shard threads that took a hand-off step, and their huge faults inside a step and not
            tids = {step["tid"] for step in steps}
            in_steps, outside = 0, 0
            for tid in tids:
                for kind, at, until, _ in trace["events"].get(tid, []):
                    if kind != "H":
                        continue
                    if any(overlap(s["began_ns"], s["began_ns"] + s["wall_ns"], at, until) for s in steps if s["tid"] == tid):
                        in_steps += 1
                    else:
                        outside += 1
            faults_rows.append((round_, side, host, len(traced), len(steps) - len(traced), in_steps, outside))
            for step in traced:
                found = joined(step, trace)
                verdicts.setdefault((side, host), {}).setdefault(found["verdict"], 0)
                verdicts[(side, host)][found["verdict"]] += 1
                print(
                    "| %d%s | %s | %s | %.0f | %.0f | %d | %d | %d | %d | %d | %.0f | %.0f | %.0f | %.0f | %s |"
                    % (
                        round_,
                        side,
                        host,
                        step["origin"],
                        step["wall_ns"] / 1000,
                        step["cpu_ns"] / 1000,
                        step["minor"],
                        step["regions"],
                        step["sized"],
                        step["finished"],
                        found["counts"]["H"],
                        found["inside"]["H"] / 1000,
                        found["alloc"] / 1000,
                        found["inside"]["C"] / 1000,
                        found["inside"]["R"] / 1000,
                        found["verdict"],
                    )
                )
        for host, labels in sorted(free_blocks(os.path.join(mem, "hosts-mm.txt")).items()):
            blocks_rows.append((round_, side, host, labels.get("start"), labels.get("end")))
    print("\n## Verdicts, by side and member\n")
    print("| side | member | verdicts |")
    print("| --- | --- | --- |")
    for (side, host), counts in sorted(verdicts.items()):
        print("| %s | %s | %s |" % (side, host, ", ".join("%s %d" % item for item in sorted(counts.items()))))
    print("\n## The steps' threads' huge faults over each trace\n")
    print("| round | member | slow steps traced | slow steps outside the trace | huge faults inside a slow step | outside one |")
    print("| --- | --- | --- | --- | --- | --- |")
    for round_, side, host, traced, untraced, in_steps, outside in faults_rows:
        print("| %d%s | %s | %d | %d | %d | %d |" % (round_, side, host, traced, untraced, in_steps, outside))
    print("\n## Each host's free 2 MiB blocks as each round's trace began and ended\n")
    print("| round | host | at its start | at its end |")
    print("| --- | --- | --- | --- |")
    for round_, side, host, start, end in blocks_rows:
        print("| %d%s | %s | %s | %s |" % (round_, side, host, start, end))


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "target/lab/o222/captures")
