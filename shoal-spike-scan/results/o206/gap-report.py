#!/usr/bin/env python3
"""O206's gap: what a scan in partitions costs its shard against one in rows, on one build, by allocator.

Reads the runs `profile.sh` wrote, one file an allocator (`gap-a-<allocator>.txt`, or the profile's own
`prof-a-<allocator>-runs.txt`): the JSON lines `what_a_body_in_partitions_costs` prints, three runs a way. A way's figure
is its median run by the shard's cpu. Outside is the shard's cpu less the parts the scan class counts: the loop's
capture and encode steps, the merges and wave readers, and the pages' tasks.

Usage: python3 -I gap-report.py <runs> [<runs> ...]
"""

import json
import sys

# the ways, in the order printed
WAYS = ["rows, max page", "partitions, default page", "partitions, max page"]

# the figures a way's median run is printed by, each with its name
FIGURES = [
    ("shard", "shard"),
    ("steps", "loop steps"),
    ("merge", "merges"),
    ("task", "tasks"),
    ("outside", "outside them"),
    ("client", "client"),
    ("seconds", "seconds"),
]


def figures_of(run):
    """A run as the figures this prints, each a row's but the seconds.

    Arguments:
        run: the run's JSON line, read
    """
    rows = run["rows"]
    counted = run["steps_cpu_ns"] + run["merge_cpu_ns"] + run["task_cpu_ns"]
    return {
        "shard": run["shards_cpu_ns"] / rows,
        "steps": run["steps_cpu_ns"] / rows,
        "merge": run["merge_cpu_ns"] / rows,
        "task": run["task_cpu_ns"] / rows,
        "outside": (run["shards_cpu_ns"] - counted) / rows,
        "client": run.get("client_cpu_ns", 0) / rows,
        "seconds": run["seconds"],
    }


def main():
    """Print each file's ways, their median run's figures, and partitions' largest page less rows'."""
    for path in sys.argv[1:]:
        runs = {}
        allocator = "?"
        for line in open(path):
            if not line.startswith("{"):
                continue
            run = json.loads(line)
            allocator = run.get("allocator", allocator)
            runs.setdefault((run["body_bytes"], run["state"], run["way"]), []).append(run)
        print(f"\n## {path}: {allocator}, ns a row, each way's median run by the shard's cpu\n")
        print("| Row | State | Way | " + " | ".join(name for _, name in FIGURES) + " |")
        print("| --- | --- | --- |" + " ---: |" * len(FIGURES))
        medians = {}
        for key in sorted(runs, key=lambda key: (-key[0], key[1] != "resident", WAYS.index(key[2]))):
            ways = sorted(runs[key], key=lambda run: run["shards_cpu_ns"])
            medians[key] = figures_of(ways[len(ways) // 2])
            cells = " | ".join(
                f"{medians[key][figure]:.4f}" if figure == "seconds" else f"{medians[key][figure]:.1f}"
                for figure, _ in FIGURES
            )
            print(f"| {key[0]} | {key[1]} | {key[2]} | {cells} |")
        print("\nPartitions at the largest page less rows at the largest page:\n")
        for body in sorted({key[0] for key in medians}, reverse=True):
            for state in ("resident", "archived"):
                rows = medians.get((body, state, "rows, max page"))
                parts = medians.get((body, state, "partitions, max page"))
                if not rows or not parts:
                    continue
                cells = ", ".join(
                    f"{name} {parts[figure] - rows[figure]:+.1f}" for figure, name in FIGURES if figure != "seconds"
                )
                print(f"- {body} B {state}: {cells}; shard ratio {parts['shard'] / rows['shard']:.3f}")


if __name__ == "__main__":
    main()
