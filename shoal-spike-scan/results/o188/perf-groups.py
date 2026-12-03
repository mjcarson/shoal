#!/usr/bin/env python3
"""O188's profile of side A: where a resident scan's shard thread spends its cycles, its encode steps taken apart.

Reads a profile `perf.sh` wrote, a whole run of `what_an_encode_step_costs` under
`perf record -C 8 -e cycles:u -F 1000 --call-graph fp`, side A built with frame pointers. Each node's shard is an executor of its own, the 64 B
items' `unnamed-1` and the kibibyte node's `unnamed-2`. Every sample of either is put in the part of a scan it fell in,
by the first marker its stack names from its leaf up: an encode step, a capture, a page's task, a page's merge, or
anything else, "other" holding the shard's inserts too. The encode steps' samples are then split by what they were
doing, the first of the leaf groups any frame names from the leaf up: the clock, the key's hash, its lookup, the
allocator, a copy, the row's serialization, or else the step's own work. On the kibibyte node the items' encode steps
are told from the events' by their table's module.

Usage: python3 -I perf-groups.py <profile>
"""

import bisect
import collections
import re
import subprocess
import sys

# libc's exported symbols, which name the bare addresses of its internals (malloc's statics among them)
LIBC = "/usr/lib/x86_64-linux-gnu/libc.so.6"

# each node's shard, by its executor's name
NODES = {"unnamed-1": "64 B items' node", "unnamed-2": "kibibyte node"}

# the part of a scan a sample fell in, by the first of these its stack names from its leaf up
PARTS = [
    ("encode", re.compile(r"encode_step")),
    ("capture", re.compile(r"read_page|capture_now|capture_ahead|walk_tablet")),
    ("task", re.compile(r"walk::rows::encode|scan_rows|walk::aggregate|PageTask|page_task")),
    ("merge", re.compile(r"PendingWalk|wave|WaveRead")),
]

# what an encode step's sample was doing, the first group any frame from the leaf up names
LEAVES = [
    ("clock", re.compile(r"clock_gettime|\[vdso\]|Instant|StepClock|thread_cpu|getrusage")),
    ("hash", re.compile(r"hash::sip|SipHasher|Hasher>::write|BuildHasher")),
    ("lookup", re.compile(r"hashbrown|hash_map|RawTable|find_inner|tablet_map|HashMap")),
    ("allocator", re.compile(r"malloc|_int_free|_int_realloc|cfree|libc:free|realloc|tcache|change_capacity|__rust_alloc|__rust_dealloc|__rust_realloc|alloc::alloc|raw_vec|RawVec|do_reserve|AlignedVec.*drop|libc:malloc")),
    ("copy", re.compile(r"memcpy|memmove|copy_from_slice|copy_nonoverlapping|libc:mem")),
    ("arena", re.compile(r"Arena|with_arena|THREAD_ARENA|ArenaHandle")),
    ("serialize", re.compile(r"rkyv|serialize|Serialize|resolve|Archived|to_bytes|Writer")),
    ("drop", re.compile(r"drop_in_place|Drop>::drop")),
]


def libc_names():
    """libc's exported symbols by address, sorted, to name a bare address by the one at or below it."""
    out = subprocess.run(["nm", "-D", "--defined-only", LIBC], capture_output=True, text=True, check=True).stdout
    named = []
    for line in out.splitlines():
        parts = line.split()
        if len(parts) >= 3 and parts[1] in "TtWwi":
            named.append((int(parts[0], 16), parts[2]))
    named.sort()
    return [address for address, _ in named], [name for _, name in named]


def libc_name(offset, addresses, names):
    """A bare libc address's name, by its offset in libc: malloc's statics, which follow `__default_morecore` up to
    `calloc`'s end, the unexported memmove and memcpy variants past `_dl_mcount_wrapper`, or the export at or below it.

    Arguments:
        offset: the address's offset in libc
        addresses: libc's exported addresses, sorted
        names: their names
    """
    at = bisect.bisect_right(addresses, offset) - 1
    named = names[at] if at >= 0 else "unknown"
    # malloc.c's statics lie between __default_morecore and the exported allocator's entries
    if named.startswith(("__default_morecore", "malloc", "__libc_malloc", "free", "__libc_free", "realloc", "calloc")):
        return "libc:malloc"
    # the string functions' IFUNC variants lie past the last export of that stretch
    if named.startswith("_dl_mcount_wrapper"):
        return "libc:memmove"
    return f"libc:{named}"


def samples(path, addresses, names):
    """Each sample of a node's shard: its thread's name, its period and its frames' names, leaf first.

    A bare libc address is named by libc's export at or below it, malloc's statics as the allocator's.

    Arguments:
        path: the profile
        addresses: libc's exported addresses, sorted
        names: their names
    """
    proc = subprocess.Popen(
        ["perf", "script", "-i", str(path), "-F", "comm,time,period,ip,sym,dsoff"],
        stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True,
    )
    head = re.compile(r"^(\S+)\s+[\d.]+:\s+(\d+)\s*$")
    frame = re.compile(r"^\s+([0-9a-f]+)\s+(.*?)\s+\(([^()+]*)(?:\+0x([0-9a-f]+))?\)\s*$")
    current = None
    for line in proc.stdout:
        line = line.rstrip("\n")
        started = head.match(line)
        if started:
            if current and current["comm"] in NODES:
                yield current
            current = {"comm": started.group(1), "period": int(started.group(2)), "frames": []}
            continue
        if current is None:
            continue
        framed = frame.match(line)
        if not framed:
            continue
        symbol, dso = framed.group(2), framed.group(3)
        offset = int(framed.group(4), 16) if framed.group(4) else 0
        # a bare libc address named by where it lies in libc: malloc's statics, a memmove variant, or the
        # export at or below it
        if "libc" in dso and (symbol.startswith("[unknown]") or not symbol):
            symbol = libc_name(offset, addresses, names)
        elif "libc" in dso:
            symbol = f"libc:{symbol}"
        elif "vdso" in dso:
            symbol = f"[vdso] {symbol}"
        current["frames"].append(symbol)
    if current and current["comm"] in NODES:
        yield current
    proc.wait()


def main():
    """Print each node's parts of its shard's cycles, and its encode steps' groups."""
    addresses, names = libc_names()
    parts = {node: collections.Counter() for node in NODES}
    groups = collections.defaultdict(collections.Counter)
    leaves = collections.defaultdict(collections.Counter)
    for s in samples(sys.argv[1], addresses, names):
        stack = s["frames"]
        joined = " | ".join(stack)
        part = next((name for name, marker in PARTS if marker.search(joined)), "other")
        parts[s["comm"]][part] += s["period"]
        if part != "encode" or not stack:
            continue
        # the items' steps from the events', by their table's module
        table = "events" if re.search(r"persistent::sorted|SortedPartition|SortedTable", joined) else "items"
        key = (s["comm"], table)
        # the frames below the step itself, the first a group names from the leaf up
        below = stack[: next((at for at, name in enumerate(stack) if "encode_step" in name), len(stack))]
        group = next((g for name in below for g, pattern in LEAVES if pattern.search(name)), "step's own")
        groups[key][group] += s["period"]
        leaves[key][f"{group}: {stack[0][:110]}"] += s["period"]
    for comm, node in NODES.items():
        total = sum(parts[comm].values())
        if not total:
            continue
        print(f"\n## The {node} (`{comm}`): its shard's cycles by part, {total / 1e9:.2f} G\n")
        print("| Part | Cycles, M | Share |")
        print("| --- | ---: | ---: |")
        for part, cycles in parts[comm].most_common():
            print(f"| {part} | {cycles / 1e6:.1f} | {cycles * 100 / total:.1f}% |")
        for table in ("items", "events"):
            encoded = sum(groups[(comm, table)].values())
            if not encoded:
                continue
            print(f"\n### The {table}' encode steps on the {node}, {encoded / 1e6:.1f} M cycles\n")
            print("| What it was doing | Cycles, M | Share |")
            print("| --- | ---: | ---: |")
            for group, cycles in groups[(comm, table)].most_common():
                print(f"| {group} | {cycles / 1e6:.1f} | {cycles * 100 / encoded:.1f}% |")
            print(f"\nTheir leaves, the most cycles first:\n")
            for name, cycles in leaves[(comm, table)].most_common(20):
                print(f"- {cycles * 100 / encoded:.1f}% `{name}`")


if __name__ == "__main__":
    main()
