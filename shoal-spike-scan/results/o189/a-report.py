#!/usr/bin/env python3
"""O189's side A in release: where a scan page's merge spends its shard's cpu, by table, state and way.

Reads the runs `a-runs.sh` wrote, `a-<allocator>.txt`, each a whole run of `what_a_merge_costs` printing a JSON line
a run of each way, three runs a way. A way's figure is the median of its runs by wall time, that run's figures. Prints,
for each allocator:

- a table a state of each part's cpu a row: the merges, their wave readers, the tasks, the loop's steps, the shard
  thread's whole and its time in the kernel, and the client's;
- a table a state of the merges' and readers' polls: a walk's, a row's, and each poll's own cpu;
- the fit of the merge's cpu (merges and readers) as a cost a walk plus a cost a partition, from the kibibyte items at
  their two densities, each way and state apart.

Usage: python3 -I a-report.py <dir of runs>
"""

import collections
import json
import statistics
import sys
from pathlib import Path


def runs_of(path):
    """Each JSON line of a run of the harness.

    Arguments:
        path: the file of its output
    """
    for line in open(path):
        if line.startswith("{"):
            yield json.loads(line)


def medians(path):
    """Each way's median run by wall time, keyed by its table's body bytes and rows, its state and its way.

    Arguments:
        path: the file of a whole run's output
    """
    by_way = collections.defaultdict(list)
    for run in runs_of(path):
        by_way[(run["body_bytes"], run["rows"], run["state"], run["way"])].append(run)
    picked = {}
    for key, runs in by_way.items():
        runs.sort(key=lambda run: run["seconds"])
        picked[key] = runs[len(runs) // 2]
    return picked


def per_row(run, nanos):
    """A figure a row the table holds.

    Arguments:
        run: the run
        nanos: the figure
    """
    return nanos / run["rows"]


def print_parts(picked, state):
    """Print each part's cpu a row for a state's runs.

    Arguments:
        picked: each way's median run
        state: resident or archived
    """
    print(f"\n#### {state}: each part's own cpu, ns a row\n")
    print("| Items | Rows | Way | Merges | Readers | Merges and readers | Tasks | Loop steps | Shard thread | Its kernel | Client | Seconds |")
    print("| ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |")
    for key in sorted(k for k in picked if k[2] == state):
        run = picked[key]
        body, rows, _, way = key
        steps = run["captures"]["cpu_ns"] + run["encodes"]["cpu_ns"]
        cells = [
            per_row(run, run["merges"]["cpu_ns"]),
            per_row(run, run["readers"]["cpu_ns"]),
            per_row(run, run["merge_cpu_ns"]),
            per_row(run, run["task_cpu_ns"]),
            per_row(run, steps),
            per_row(run, run["shards_cpu_ns"]),
            per_row(run, run["shard_threads"]["system_ns"]),
            per_row(run, run["client_cpu_ns"]),
        ]
        figures = " | ".join(f"{cell:,.0f}" for cell in cells)
        print(f"| {body} B | {rows:,} | {way} | {figures} | {run['seconds']:.3f} |")


def print_polls(picked, state):
    """Print the merges' and readers' polls for a state's runs.

    Arguments:
        picked: each way's median run
        state: resident or archived
    """
    print(f"\n#### {state}: polls\n")
    print("| Items | Rows | Way | Walks | Rows a walk | Merge polls a walk | Its cpu a poll, ns | Reader polls a walk | Its cpu a poll, ns | Shard runs a walk | Map reads | Map pages cached | Archive reads a walk | Validated bytes a row |")
    print("| ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |")
    for key in sorted(k for k in picked if k[2] == state):
        run = picked[key]
        body, rows, _, way = key
        walks = max(run["walks"], 1)
        merges, readers = run["merges"], run["readers"]
        merge_poll = merges["cpu_ns"] / max(merges["polls"], 1)
        reader_poll = readers["cpu_ns"] / max(readers["polls"], 1)
        print(
            f"| {body} B | {rows:,} | {way} | {run['walks']:,} | {run['partitions'] / walks:.1f} | "
            f"{merges['polls'] / walks:.2f} | {merge_poll:,.0f} | {readers['polls'] / walks:.2f} | {reader_poll:,.0f} | "
            f"{run['shard_threads']['runs'] / walks:.2f} | {run['map_reads']:,} | {run['map_cached']:,} | "
            f"{run['reads'] / walks:.2f} | {run['validated_bytes'] / run['rows']:,.0f} |"
        )


def print_fit(picked):
    """Print the merge's cpu as a cost a walk plus a cost a partition, from the kibibyte items' two densities.

    Arguments:
        picked: each way's median run
    """
    print("\n#### The merge's cpu as a cost a walk and a cost a partition (kibibyte items, two densities)\n")
    print("| State | Way | Walk, ns | Partition, ns | A walk's share at 200,000 rows |")
    print("| --- | --- | ---: | ---: | ---: |")
    dense = [k for k in picked if k[0] == 1000]
    rows = sorted({k[1] for k in dense})
    if len(rows) < 2:
        return
    sparse_rows, full_rows = rows[0], rows[-1]
    for state in ("resident", "archived"):
        for way in sorted({k[3] for k in dense if k[2] == state}):
            full = picked.get((1000, full_rows, state, way))
            sparse = picked.get((1000, sparse_rows, state, way))
            if not full or not sparse:
                continue
            # two equations, merge = walk * walks + part * partitions, solved for walk and part
            (w1, p1, m1) = (full["walks"], full["partitions"], full["merge_cpu_ns"])
            (w2, p2, m2) = (sparse["walks"], sparse["partitions"], sparse["merge_cpu_ns"])
            det = w1 * p2 - w2 * p1
            if det == 0:
                continue
            walk = (m1 * p2 - m2 * p1) / det
            part = (w1 * m2 - w2 * m1) / det
            share = walk * w1 / m1 if m1 else 0.0
            print(f"| {state} | {way} | {walk:,.0f} | {part:,.0f} | {share * 100:.0f}% |")


def main():
    """Print side A's tables for each allocator's run."""
    for path in sorted(Path(sys.argv[1]).glob("a-*.txt")):
        allocator = path.stem.removeprefix("a-")
        picked = medians(path)
        print(f"\n### On {allocator}")
        for state in ("resident", "archived"):
            print_parts(picked, state)
            print_polls(picked, state)
        print_fit(picked)


if __name__ == "__main__":
    main()
