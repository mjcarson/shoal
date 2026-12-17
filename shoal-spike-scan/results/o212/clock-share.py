#!/usr/bin/env python3
"""O212's profiles: the thread clock's share of a scan's shard, side A against side B.

Reads what O189's `perf-groups.py` printed for each side's profile, a section a table and state, and sums in each:
the shard thread's kernel cycles its "clock syscall" group took, whichever part's they were (the thread-cpu clock's
system calls: a page part's polls' in "other" and "reader", F130's steps' in "encode" and "capture"), and the user
cycles the merge's and the readers' "clock" groups took (libc's call into the kernel and the vDSO's wall). Prints each
as millions of cycles and as a share of the shard's cycles in that table and state.

Usage: python3 -I clock-share.py <side A's groups> <side B's groups>
"""

import re
import sys

# a section's heading: its table and state, and the shard's cycles in it
SECTION = re.compile(r"^## (.*): the shard's cycles by part, ([0-9.]+) G")
# a kernel group's row, by part: | part | clock syscall | M cycles | share |
KERNEL = re.compile(r"^\| (\w+) \| clock syscall \| ([0-9.]+) \|")
# a user group's row of the merge's or the readers' cycles: | clock | M cycles | share |
USER = re.compile(r"^\| clock \| ([0-9.]+) \|")


def shares(path):
    """Each section's shard cycles, the clock syscall's kernel cycles by part, and the clock's user cycles.

    Arguments:
        path: the groups perf-groups.py printed
    """
    sections = {}
    name = None
    for line in open(path):
        heading = SECTION.match(line)
        if heading:
            name = heading.group(1)
            sections[name] = {"shard_m": float(heading.group(2)) * 1000, "kernel": {}, "user_m": 0.0}
            continue
        if name is None:
            continue
        kernel = KERNEL.match(line)
        if kernel:
            parts = sections[name]["kernel"]
            parts[kernel.group(1)] = parts.get(kernel.group(1), 0.0) + float(kernel.group(2))
            continue
        user = USER.match(line)
        if user:
            sections[name]["user_m"] += float(user.group(1))
    return sections


def main():
    """Print each table and state's clock cycles, side against side."""
    sides = {"A": shares(sys.argv[1]), "B": shares(sys.argv[2])}
    print("| Table and state | Side | Shard, G | Clock syscall, pages' polls (other, reader), M | "
          "Clock syscall, F130's steps (encode, capture), M | Clock, user, M | Clock in all, share of the shard |")
    print("| --- | --- | ---: | ---: | ---: | ---: | ---: |")
    for name in sides["A"]:
        for side in ("A", "B"):
            section = sides[side].get(name)
            if section is None:
                continue
            pages = sum(m for part, m in section["kernel"].items() if part in ("other", "reader", "merge", "task"))
            steps = sum(m for part, m in section["kernel"].items() if part in ("encode", "capture"))
            whole = pages + steps + section["user_m"]
            print(f"| {name} | {side} | {section['shard_m'] / 1000:.2f} | {pages:,.0f} | {steps:,.0f} | "
                  f"{section['user_m']:,.0f} | {100 * whole / section['shard_m']:.1f}% |")


if __name__ == "__main__":
    main()
