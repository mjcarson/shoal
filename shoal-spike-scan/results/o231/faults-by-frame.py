#!/usr/bin/env python3
"""O231's fault profile, by where it lands: a node's shard threads' minor faults, from `perf script`, grouped by the
first engine frame of each and the allocation that grew under it, or by the callers above a frame named.

Reads the text `sudo -n perf script -i <data> -F comm,tid,ip,sym` writes, a header line a sample and its frames each
led by a tab, and keeps the samples of the shard threads (comm `unnamed-N`). The text runs to hundreds of MB, so
it is read a line at a time.

Usage:
    python3 -I faults-by-frame.py <perf script text> [top]                 # by first engine frame
    python3 -I faults-by-frame.py <perf script text> --callers <frame>    # the three callers above a frame
"""

import collections
import re
import sys


def samples(path):
    """Each shard thread's sample's frames, innermost first.

    Arguments:
        path: the text perf script wrote
    """
    head, frames = None, []
    for line in open(path, errors="replace"):
        # a blank line ends a sample
        if not line.strip():
            if head and head.split()[0].startswith("unnamed"):
                yield frames
            head, frames = None, []
            continue
        # a frame is led by a tab: its address, then its symbol
        if line.startswith("\t"):
            frames.append(line.strip().split(" ", 1)[-1])
            continue
        # anything else heads the next sample
        if head and head.split()[0].startswith("unnamed"):
            yield frames
        head, frames = line.strip(), []
    if head and head.split()[0].startswith("unnamed"):
        yield frames


def by_first_frame(path, top):
    """Print the shard threads' faults by their first engine frame and the allocation that grew under it.

    Arguments:
        path: the text perf script wrote
        top: how many groups to print
    """
    counts = collections.Counter()
    for frames in samples(path):
        # the first frame of the engine or the harness, and the grow, push or clone below it if any
        first = next((f for f in frames if "shoal_core::" in f or "scan_aggregates" in f), frames[0] if frames else "?")
        grow = next((f for f in frames if re.search(r"::grow|reserve|with_capacity|finish_grow|::extend|::push|::clone|to_vec", f)), "")
        counts[(first[:230], grow[:110])] += 1
    print("shard faults", sum(counts.values()))
    for (first, grow), count in counts.most_common(top):
        print(count, first, f"  [via {grow}]" if grow else "")


def by_callers(path, frame):
    """Print the three callers above a frame, for the shard threads' faults whose stack holds it.

    Arguments:
        path: the text perf script wrote
        frame: text a frame's symbol holds
    """
    counts = collections.Counter()
    for frames in samples(path):
        # the frame's first place in the stack, and the three frames above it
        for at, symbol in enumerate(frames):
            if frame in symbol:
                counts[" <- ".join(caller[:120] for caller in frames[at + 1:at + 4])] += 1
                break
    for callers, count in counts.most_common(8):
        print(count, callers)


def main():
    """Print the report the arguments ask for."""
    if len(sys.argv) > 3 and sys.argv[2] == "--callers":
        by_callers(sys.argv[1], sys.argv[3])
    else:
        by_first_frame(sys.argv[1], int(sys.argv[2]) if len(sys.argv) > 2 else 20)


if __name__ == "__main__":
    main()
