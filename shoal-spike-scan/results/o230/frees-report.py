#!/usr/bin/env python3
"""O230: what empties the pages a paced scan's shards later hand back to the kernel, by who freed what.

Reads every `<arm>.frees` file in a run's captures, `o230-frees.bt`'s maps every 5 s (`m24-exit-lab.sh`'s
`freestrace=1`), and the arm's capture beside it (`<arm>.json`) for the scan's window on the wall. Only the 5 s
blocks wholly inside the scan's window are summed, as bytes a second. A block's line `W <wall> T <at>` is printed
at its end, so it covers the five seconds before its wall second.

The three kinds of what the trace counts:

- *retired*: the pages a thread's own free emptied (`_mi_page_retire`), by the free's stack;
- *freed across*: the blocks a thread freed that another thread owns (`mi_free_block_mt`), by the free's stack. The
  page they lie in empties later, when its own thread collects them;
- *emptied*: the pages handed back to their segment, their purge scheduled (`_mi_segment_page_free`), by whatever
  handed them back, an allocation's collection for a page another thread's frees emptied.

An arm is `r<round>-pace-<tag><side>`, its side an upper-case letter or none. Prints, for each kind, each arm's
bytes a second; then each kind by block size and by family of frames, each paced tag against its unpaced one; and
then each kind's heaviest stacks beside a paced scan, so a reader can name them.

Usage: python3 -I frees-report.py <captures dir> [paced tag; p25f] [unpaced tag; nonef] [stacks to print; 12]
"""

import json
import os
import re
import statistics
import subprocess
import sys

# the kinds of map, as the trace names them, by stack and by block size, and as the tables name them
KINDS = [
    ("retired", "retired_class", "retired by their own thread's free"),
    ("xfree", "xfree_class", "freed across threads"),
    ("emptied", "emptied_class", "emptied back to their segment"),
]

# the families a stack is put in, by the first of their patterns any of its frames holds, in this order: the scan's
# own structures first, then the shard's other work
FAMILIES = [
    ("a rows page's chunk root", ("RowsBody", "Gathering", "walk::rows")),
    ("a scan answer's range", ("RangeParts", "RangePart", "ChunkBytes", "AnswerHolds", "into_range")),
    ("an encode step's copy", ("StepCopy", "StepSerializer", "KeptCopies")),
    ("a body in partitions", ("PartitionBody", "Laying", "walk::body")),
    ("a fold's pieces", ("FoldedPieces", "FoldAhead", "fold")),
    ("a scan page's own", ("ScanRead", "PageDraws", "scan_reply", "shard::scan", "scans::")),
    ("the walk", ("tables::walk", "shard::walk")),
    ("a connection's writer or reader", ("conn", "relay", "listener", "ConnShared")),
    ("the apply path", ("apply", "intent", "Intent")),
    ("merges", ("compactor", "Compactor", "merge", "Merge")),
    ("eviction", ("evict", "Evict")),
    ("the WAL", ("wal::",)),
    ("messages between shards", ("kanal", "messages::", "comms::")),
]

# frames of the allocator and of Rust's glue around it, passed over when a stack is named by its own code: a drop's
# glue is kept, since it names what was dropped
GLUE = ("mi_", "_mi_", "__rust_", "__rdl_", "alloc::alloc::", "<alloc::alloc::Global", "mimalloc::", "<mimalloc::", "0x")


def demangled(frames):
    """Each frame as a reader names it: its offset and LLVM's suffix cut, Rust's v0 names demangled by c++filt, and
    each crate's disambiguator cut.

    Arguments:
        frames: the frames as bpftrace printed them
    """
    # each frame's symbol alone, its offset and any `.llvm.<n>` LLVM gave a local copy cut
    bare = {frame: re.sub(r"\.llvm\.\d+$", "", re.sub(r"\+\d+$", "", frame)) for frame in frames}
    symbols = sorted(set(bare.values()))
    names = dict(zip(symbols, symbols))
    try:
        # every symbol through one c++filt, a line each, in order
        out = subprocess.run(["c++filt", "-s", "rust"], input="\n".join(symbols) + "\n", capture_output=True, text=True,
                             check=True).stdout.splitlines()
        if len(out) == len(symbols):
            names = dict(zip(symbols, out))
    except (OSError, subprocess.CalledProcessError):
        pass
    # a crate's disambiguator, `core[645f4c3e01480c61]`, says nothing a reader needs
    return {frame: re.sub(r"\[[0-9a-f]{1,16}\]", "", names[bare[frame]]) for frame in frames}


def parse(path):
    """Every block of a trace's file: its wall second, and each map by its key, a stack's frames as a tuple.

    Arguments:
        path: the file
    """
    blocks, block, stack, name = [], None, None, None
    head = re.compile(r"^W (\d+) T (\d+)$")
    flat = re.compile(r"^@(\w+)\[(\d+)\]: (\d+)$")
    with open(path) as lines:
        for raw in lines:
            line = raw.rstrip("\n")
            found = head.match(line.strip())
            if found:
                # a block ends with its own line, the maps after it
                block = {"wall": int(found.group(1)), "maps": {}}
                blocks.append(block)
                continue
            if block is None:
                continue
            if stack is not None:
                # a stack's frames until its close, which carries its value
                closed = re.match(r"^\]: (\d+)$", line.strip())
                if closed:
                    block["maps"].setdefault(name, {})[tuple(stack)] = int(closed.group(1))
                    stack = None
                elif line.strip():
                    stack.append(line.strip())
                continue
            opened = re.match(r"^@(\w+)\[$", line.strip())
            if opened:
                name, stack = opened.group(1), []
                continue
            found = flat.match(line.strip())
            if found:
                block["maps"].setdefault(found.group(1), {})[int(found.group(2))] = int(found.group(3))
    return blocks


def window(caps, arm):
    """The scan's window on the wall, its first and last milliseconds, from the arm's capture, or none.

    Arguments:
        caps: the captures' directory
        arm: the arm's name
    """
    path = os.path.join(caps, f"{arm}.json")
    if not os.path.exists(path):
        return None
    capture = json.load(open(path))
    start = capture["started_unix_ms"] + capture["marks"]["scan"] * 1000
    scan = capture.get("scan")
    end = start + (scan["millis"] if scan else (capture["marks"]["after"] - capture["marks"]["scan"]) * 1000)
    return start, end


def summed(blocks, span):
    """Each map summed over the blocks wholly inside a window, a second, and the seconds they cover.

    Arguments:
        blocks: the trace's blocks
        span: the window's first and last milliseconds on the wall, or none for every block but the first and last
    """
    if span is None:
        inside = blocks[1:-1]
    else:
        first, last = span
        # a block printed at its end covers the five seconds before it, placed on the wall to within a second
        inside = [block for block in blocks if block["wall"] * 1000 - 5000 >= first and block["wall"] * 1000 + 1000 <= last]
    secs = 5.0 * len(inside)
    out = {}
    for block in inside:
        for name, values in block["maps"].items():
            into = out.setdefault(name, {})
            for key, value in values.items():
                into[key] = into.get(key, 0) + value
    if secs:
        out = {name: {key: value / secs for key, value in values.items()} for name, values in out.items()}
    return out, secs


def own_frames(stack):
    """A stack's frames past the allocator's and Rust's glue around it, its innermost first.

    Arguments:
        stack: its frames as `demangled` named them, innermost first
    """
    frames = []
    for frame in stack:
        # the allocator's frames before the first of the stack's own are passed over
        if not frames and frame.startswith(GLUE):
            continue
        frames.append(frame)
    return frames


def family(stack):
    """The family a stack is put in: the first of FAMILIES any of its frames names, else its first own frame.

    Arguments:
        stack: its frames, innermost first
    """
    for label, patterns in FAMILIES:
        if any(pattern in frame for frame in stack for pattern in patterns):
            return label
    frames = own_frames(stack)
    return f"other: {frames[0][:90]}" if frames else "other: unresolved"


def spread(values):
    """A figure over its rounds: the median, the least and the greatest, or none with no round's value.

    Arguments:
        values: its rounds' values
    """
    values = [value for value in values if value is not None]
    if not values:
        return None
    return statistics.median(values), min(values), max(values)


def shown(value, scale=1.0 / 1048576.0, digits=2):
    """A figure's median and range, in MiB a second by default.

    Arguments:
        value: the median, least and greatest, or none
        scale: what each is multiplied by
        digits: the digits after the point
    """
    if value is None:
        return "-"
    median, least, greatest = (part * scale for part in value)
    return f"{median:,.{digits}f} [{least:,.{digits}f}, {greatest:,.{digits}f}]"


def main():
    """Print each kind's bytes a second by arm, by block size and by family, and the heaviest stacks beside the
    paced scan."""
    caps = sys.argv[1]
    paced = sys.argv[2] if len(sys.argv) > 2 else "p25f"
    unpaced = sys.argv[3] if len(sys.argv) > 3 else "nonef"
    top = int(sys.argv[4]) if len(sys.argv) > 4 else 12
    # every traced arm, by its tag and side, each round's maps a second beside its scan
    arms = {}
    for entry in sorted(os.listdir(caps)):
        named = re.match(r"^r(\d+)-pace-([a-z0-9]+)([A-Z]?)\.frees$", entry)
        if not named:
            continue
        arm = entry[: -len(".frees")]
        maps, secs = summed(parse(os.path.join(caps, entry)), window(caps, arm))
        if secs:
            arms.setdefault((named.group(2), named.group(3)), []).append((int(named.group(1)), maps, secs))
    # every stack's frames named once, through one demangling of them all
    raw = {frame for rounds in arms.values() for _, maps, _ in rounds for by_stack, _, _ in KINDS
           for stack in maps.get(by_stack, {}) for frame in stack}
    names = demangled(raw)
    for rounds in arms.values():
        for _, maps, _ in rounds:
            for by_stack, _, _ in KINDS:
                named = {}
                for stack, value in maps.get(by_stack, {}).items():
                    key = tuple(names[frame] for frame in stack)
                    named[key] = named.get(key, 0.0) + value
                maps[by_stack] = named
    sides = sorted({side for _, side in arms})
    print(f"# O230: what empties the pages beside a scan, {len(arms)} traced arms\n")
    print("Every figure is MiB a second beside the scan, the median of its rounds [least, greatest].\n")
    # each kind's whole, by arm
    print("| Arm | Rounds | Seconds a round | " + " | ".join(label[0].upper() + label[1:] for _, _, label in KINDS) + " |")
    print("| --- | ---: | ---: | " + " | ".join("---:" for _ in KINDS) + " |")
    for (tag, side), rounds in sorted(arms.items()):
        cells = [shown(spread([sum(maps.get(by_class, {}).values()) for _, maps, _ in rounds])) for _, by_class, _ in KINDS]
        secs = statistics.median(secs for _, _, secs in rounds)
        print(f"| {tag}{side} | {len(rounds)} | {secs:.0f} | " + " | ".join(cells) + " |")
    # each kind by block size and by family, the paced tag against the unpaced one, side by side
    for by_stack, by_class, label in KINDS:
        for title, key_of, maps_of in (
            ("block size, bytes", lambda key: key, lambda maps: maps.get(by_class, {})),
            ("family", None, lambda maps: maps.get(by_stack, {})),
        ):
            print(f"\n## {label[0].upper() + label[1:]}, by {title}\n")
            for side in sides:
                rows = {}
                for tag in (paced, unpaced):
                    for _, maps, _ in arms.get((tag, side), []):
                        grouped = {}
                        for key, value in maps_of(maps).items():
                            name = key_of(key) if key_of else family(key)
                            grouped[name] = grouped.get(name, 0.0) + value
                        for name, value in grouped.items():
                            rows.setdefault(name, {}).setdefault(tag, []).append(value)
                if not rows:
                    continue
                rounds = {tag: len(arms.get((tag, side), [])) for tag in (paced, unpaced)}
                # a round with none of a row counts it as nought
                pad = lambda values, tag: values + [0.0] * (rounds[tag] - len(values))
                ordered = sorted(rows.items(), key=lambda item: -statistics.median(pad(item[1].get(paced, []), paced) or [0.0]))
                print(f"Side {side or '(one build)'}:\n")
                print(f"| {title[0].upper() + title[1:]} | {paced} | {unpaced} | Paced less unpaced, medians |")
                print("| --- | ---: | ---: | ---: |")
                for name, by_tag in ordered[:top]:
                    p = spread(pad(by_tag.get(paced, []), paced))
                    u = spread(pad(by_tag.get(unpaced, []), unpaced))
                    less = ((p[0] if p else 0.0) - (u[0] if u else 0.0)) / 1048576.0
                    print(f"| {name} | {shown(p)} | {shown(u)} | {less:+,.2f} |")
                print()
    # the heaviest stacks of each kind beside the paced scan, summed over its rounds
    for by_stack, _, label in KINDS:
        print(f"\n## The heaviest stacks {label}, beside the paced scan ({paced})\n")
        for side in sides:
            stacks = {}
            rounds = arms.get((paced, side), [])
            for _, maps, _ in rounds:
                for stack, value in maps.get(by_stack, {}).items():
                    stacks[stack] = stacks.get(stack, 0.0) + value / max(len(rounds), 1)
            for stack, value in sorted(stacks.items(), key=lambda item: -item[1])[:top]:
                frames = own_frames(stack)
                print(f"- side {side or '-'}, {value / 1048576.0:,.2f} MiB a second, {family(stack)}:")
                for frame in frames[:8]:
                    print(f"  - `{frame[:160]}`")
            print()


if __name__ == "__main__":
    main()
