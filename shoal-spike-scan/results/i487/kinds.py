#!/usr/bin/env python3
"""Item 487's long holds counted by kind: holds.py's markdown table read back, each verdict split once more.

An `own merge` is split by whether its hold read a page off its device (resumed after the read) or found every page in
the cache, and an `own fill` by whether its hold made a new 4,112-byte page (`a4112` in its allocator log: a read into a
cache not yet full). Each merge's wall a key is listed by host.

    python3 -I holds.py <run output>... --markdown > holds.md
    python3 -I kinds.py holds.md
"""

import collections
import re
import sys


def main(path):
    """Print each host's holds by kind, and each own merge's wall a key

    Arguments:
        path: holds.py's markdown output
    """
    kinds = collections.Counter()
    per_key = collections.defaultdict(list)
    for line in open(path):
        # only the holds' rows, never a header or a summary row
        if not line.startswith("| ") or line.startswith("| Run") or line.startswith("| ---"):
            continue
        fields = [field.strip() for field in line.strip().strip("|").split("|")]
        if len(fields) < 13:
            continue
        _run, host, _cpu, _wall, keys, _rows, parts, counts, alog, _faults, _calls, _irqs, verdict = fields[:13]
        kind = verdict
        # a merge resumed after a page read, or one that found every page cached
        if verdict.startswith("own merge"):
            kind += " after a page read" if "page_reads" in counts else " from the cache"
        # a fill that made a new page, or one that made none
        if verdict.startswith("own fill"):
            kind += " into a cache not full (a4112)" if "a4112" in alog else " (no new page)"
        kinds[(host, kind)] += 1
        # a merge's wall a key, where it counted any
        merge = re.search(r"mer ([\d.]+)", parts)
        if verdict.startswith("own merge") and merge and keys != "0":
            per_key[host].append(round(float(merge.group(1)) / max(1, int(keys)), 2))
    for key in sorted(kinds):
        print(*key, kinds[key], sep=" | ")
    for host, values in per_key.items():
        print(host, "merge us a key", sorted(values))


if __name__ == "__main__":
    main(sys.argv[1])
