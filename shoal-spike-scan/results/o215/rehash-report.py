#!/usr/bin/env python3
"""O215: a run's hashbrown rehashes past 200 us, by the table they grew, joined to its merge polls past 1 ms.

Usage: python3 -I rehash-report.py <dir> <name>

Reads <dir>/<name>.out, o215-rehash.bt's lines, and <dir>/<name>.jsonl, what_a_merge_holds' line for each run. A
rehash is joined to a kept long poll of the same thread whose interval, its end less its wall, holds the rehash's end,
modulo 2^32 us, since the probe prints its end's low 32 bits.
"""

import json
import sys

WRAP = 1 << 32

# what each table's symbol names it by, first match wins
KINDS = [
    ("MaybeLoaded", "a tablet's resident map (MaybeLoaded partitions)"),
    ("lru6KeyRef", "a shard's eviction list (EvictionList's LruCache)"),
    ("UnsortedIntents", "a merge's changes (intents by partition)"),
    ("UnsortedPartition", "a merge's loaded partitions"),
    ("HashSet", "u64 to a set of tables: a merge's loaded partitions, folded (see the README)"),
    ("openraft", "openraft's entries"),
]


def kind_of(probe):
    """Name the table a rehash's probe grew, by its symbol."""
    # the first known name in the symbol
    for needle, name in KINDS:
        if needle in probe:
            return name
    return probe.rsplit(":", 1)[-1][:80]


def main():
    """Print the rehashes by table and the long merge polls that held one."""
    directory, name = sys.argv[1], sys.argv[2]
    # every rehash the probe printed
    rehashes = []
    with open(f"{directory}/{name}.out", encoding="utf-8") as lines:
        for line in lines:
            if not line.startswith("R "):
                continue
            _, end, tid, took, probe = line.split(" ", 4)
            rehashes.append({"end": int(end), "tid": int(tid), "us": int(took), "kind": kind_of(probe.strip())})
    # every run's kept long polls
    runs = [json.loads(line) for line in open(f"{directory}/{name}.jsonl", encoding="utf-8") if line.strip()]
    print(f"# O215's rehashes: {name}\n")
    print(f"{len(rehashes)} rehashes past 200 µs over {len(runs)} run(s).\n")
    print("| Table | Past 200 µs | Past 1 ms | Longest, µs |")
    print("| --- | ---: | ---: | ---: |")
    kinds = {}
    for rehash in rehashes:
        seen = kinds.setdefault(rehash["kind"], [0, 0, 0])
        seen[0] += 1
        seen[1] += rehash["us"] > 1000
        seen[2] = max(seen[2], rehash["us"])
    for kind, (count, past, longest) in sorted(kinds.items(), key=lambda item: -item[1][2]):
        print(f"| {kind} | {count} | {past} | {longest:,} |")
    print("\n## Merge polls past 1 ms that held a rehash\n")
    print("| Round | Phases | Steps | cpu, µs | wall, µs | Rehash | Its µs | Ended before the poll, µs |")
    print("| ---: | --- | --- | ---: | ---: | --- | ---: | ---: |")
    held = 0
    polls = 0
    for run in runs:
        for poll in run.get("long_polls_each", []):
            polls += 1
            # the poll's interval on the probe's clock
            end = (poll["ended_mono_ns"] // 1000) % WRAP
            wall = poll["wall_ns"] // 1000
            for rehash in rehashes:
                if rehash["tid"] != poll["tid"]:
                    continue
                before = (end - rehash["end"]) % WRAP
                if before <= wall:
                    held += 1
                    steps = f"{poll['from'].rsplit('/', 1)[-1]} to {poll['to'].rsplit('/', 1)[-1]}"
                    print(f"| {run['round']} | {'+'.join(poll['phases'])} | {steps} | {poll['cpu_ns'] // 1000:,} | "
                          f"{wall:,} | {rehash['kind']} | {rehash['us']:,} | {before} |")
    print(f"\n{held} of {polls} kept polls held a rehash past 200 µs.\n")
    print("## The runs' inserts\n")
    for run in runs:
        print(f"- round {run['round']}: longest insert {run['insert_max_us'] / 1000:.1f} ms, "
              f"p99.9 {run['insert_p999_us'] / 1000:.2f} ms, {run['insert_per_sec']:,.0f} a second")


if __name__ == "__main__":
    main()
