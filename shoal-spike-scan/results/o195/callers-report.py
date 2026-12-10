#!/usr/bin/env python3
"""O195's callers report: the user stacks a run's trace summed, from inproc.sh's runs with o195-burst-callers.bt or
o195-page-frees.bt.

    python3 -I shoal-spike-scan/results/o195/callers-report.py <runs directory> [frames]

Each run's trace prints, every 5 s, `T <at>` and maps keyed by a user stack: o195-burst-callers.bt's `@inlong` and
`@all` (µs of returns made inside a burst already past 100 µs, and of every return), o195-page-frees.bt's
`@freed_bytes` and `@freed_pages` (the pages emptied back to their segments). Only the blocks wholly inside the run's
window (`window_mono_ns` of its line) are kept, and what bpftrace prints at its exit, after a blank line, is no
block's. Each frame is demangled (GNU c++filt), its crates' disambiguators and offsets dropped, and each stack trimmed
of the allocator's, libc's and the global allocator's frames on top. Then, for each map, its stacks are summed over the
runs and printed: summed by the first frame naming a shoal crate or the harness (with each other map's figure for the
same frame), then its top stacks, each with its first `frames` frames (12 unless named).
"""

import collections
import json
import pathlib
import re
import subprocess
import sys

# frames of the allocator, libc, the kernel's entry and the global allocator, trimmed off a stack's top
ALLOCATOR = re.compile(r"^(madvise|munmap|__munmap|__madvise|_mi_|mi_|syscall|__GI_|_dl_|0x|__rust_|__rdl_|"
                       r"<mimalloc::|<merge_holds::Chosen|alloc::alloc::|<alloc::alloc::Global)")
# a crate's disambiguator, as v0 demangling prints it
CRATE = re.compile(r"\[[0-9a-f]{16}\]")
# a symbol's hash, as legacy demangling prints it, and an LLVM suffix
HASH = re.compile(r"(::h[0-9a-f]{16}|\.llvm\.\d+)")
# a frame's offset
OFFSET = re.compile(r"\+\d+$")


def demangled(symbols):
    """Each symbol demangled by GNU c++filt, which reads Rust's v0 and legacy manglings, by its mangled name"""
    symbols = sorted(symbols)
    if not symbols:
        return {}
    out = subprocess.run(["c++filt"], input="\n".join(symbols), capture_output=True, text=True, check=True).stdout
    return dict(zip(symbols, out.splitlines()))


def blocks(trace):
    """Every 5 s block of a trace: its monotonic end and its maps, each a stack (raw frames) to its figure"""
    out = []
    current = None
    key, name = None, None
    for raw in trace.read_text(errors="replace").splitlines():
        line = raw.rstrip()
        if line.startswith("T "):
            current = {"at": int(line.split()[1]), "maps": collections.defaultdict(collections.Counter)}
            out.append(current)
        elif line.startswith("@") and line.endswith("["):
            name = line[1:-1]
            key = []
        elif key is not None and line.startswith("]: "):
            if current is not None:
                frames = tuple(OFFSET.sub("", frame.strip()) for frame in key if frame.strip())
                current["maps"][name][frames] += int(line[3:])
            key, name = None, None
        elif key is not None:
            key.append(line)
        elif line == "":
            # bpftrace prints its maps at its exit after a blank line, outside any block: the process's exit
            current = None
    return out


def trimmed(frames, names):
    """A stack's frames demangled and shortened, the allocator's on top dropped"""
    out = [HASH.sub("", CRATE.sub("", names.get(frame, frame))) for frame in frames]
    while out and ALLOCATOR.match(out[0]):
        out.pop(0)
    return tuple(out)


def shoal_frame(frames):
    """The first frame naming a shoal crate or the harness, or the first frame at all"""
    for frame in frames:
        if "shoal" in frame or "merge_holds" in frame:
            return frame
    return frames[0] if frames else "(no frame)"


def shown(name, value):
    """A map's figure as text: µs as ms, bytes as MiB, a count whole"""
    if name in ("inlong", "all"):
        return f"{value / 1000:,.1f} ms"
    if name.endswith("bytes"):
        return f"{value / 2**20:,.1f} MiB"
    return f"{value:,}"


def main():
    if len(sys.argv) not in (2, 3):
        sys.exit(__doc__)
    runs_dir = pathlib.Path(sys.argv[1])
    depth = int(sys.argv[2]) if len(sys.argv) == 3 else 12
    raw = collections.defaultdict(collections.Counter)
    used = []
    for line_path in sorted(runs_dir.glob("*-r*.jsonl")):
        lines = [line for line in line_path.read_text().splitlines() if line.strip()]
        trace = line_path.with_suffix(".trace")
        if not lines or not trace.exists():
            continue
        start_ms, end_ms = (ns // 1_000_000 for ns in json.loads(lines[0])["window_mono_ns"])
        kept = [block for block in blocks(trace) if start_ms + 5000 <= block["at"] <= end_ms]
        for block in kept:
            for name, stacks in block["maps"].items():
                raw[name].update(stacks)
        used.append(f"{line_path.stem} ({len(kept)} blocks of 5 s)")
    # every frame demangled at once, then every stack trimmed
    mangled = {frame for stacks in raw.values() for frames in stacks for frame in frames if frame.startswith("_")}
    names = demangled(mangled)
    maps = {name: collections.Counter() for name in raw}
    for name, stacks in raw.items():
        for frames, value in stacks.items():
            maps[name][trimmed(frames, names)] += value
    by_frame = {name: collections.Counter() for name in maps}
    for name, stacks in maps.items():
        for frames, value in stacks.items():
            by_frame[name][shoal_frame(frames)] += value
    totals = "; ".join(f"`@{name}` {shown(name, sum(stacks.values()))}" for name, stacks in maps.items())
    print(f"# O195's stacks: {runs_dir.name}\n")
    print(f"Runs: {', '.join(used)}. {totals}.\n")
    for name, stacks in maps.items():
        total = max(sum(stacks.values()), 1)
        others = [other for other in maps if other != name]
        print(f"## `@{name}` by the first shoal frame\n")
        print(f"| First shoal frame | `@{name}` | Share | " + " | ".join(f"`@{other}`" for other in others) + " |")
        print("| --- | ---: | ---: | " + " | ".join("---:" for _ in others) + " |")
        for frame, value in by_frame[name].most_common(15):
            cells = [shown(other, by_frame[other][frame]) for other in others]
            print(f"| `{frame[:220]}` | {shown(name, value)} | {value / total:.1%} | " + " | ".join(cells) + " |")
        print(f"\n## `@{name}`'s top stacks\n")
        for frames, value in stacks.most_common(6):
            print(f"### {shown(name, value)}, {value / total:.1%}\n")
            print("```")
            print("\n".join(frame[:220] for frame in frames[:depth]))
            print("```\n")


if __name__ == "__main__":
    main()
