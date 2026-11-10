"""O147's A/B: where each side's shards' io_uring workers ran, and what each shard lost off its cpu

Reads every node's threads at each capture's start and end, as m23-lab.sh's `node_threads` writes them and
`fetch` copies them: `<out>/threads/<capture>-threads.txt.gz` for the cell's and Big's captures, and
`<out>/mixed/mixed-r<n>-<side>/threads.txt.gz` for the mixed bench. A capture's side is in its name
(`cell-r<n>-<side>-...`, `mixed-r<n>-<side>`) or beside it (`<out>/m23/m23-r<n>-side.txt`). Each line is
`<when> <host> <unix time> <tid> <name> <cpus> <run ns> <run-queue wait ns> <slices> <voluntary> <involuntary>`.

For each capture and host the shards are the threads named `unnamed-*` on one cpu whose rings started io-wq
workers (`iou-wrk-<tid>`); a shard's blocking thread shares its name and starts none. Over the capture it reads:

- each shard's run-queue wait and its involuntary switches a second, the median of the host's shards and its
  worst: a shard runnable but off its cpu, O147's figure;
- the cpu its shards' io-wq workers ran, a second, summed: only the workers alive at both ends, so a floor,
  since io-wq ends a worker idle 5 s and starts another as it is needed;
- the cpus every shard's workers and blocking thread may run on, which is where a side put them.

Then the placements by side and host, every capture's figures, and each pair of sides as a median and range a
side, their ratio and whether the ranges are disjoint, which is all a difference is judged by.

    python3 -I shoal-spike-scan/results/o147-threads-report.py shoal-spike-scan/results/o147
"""

import gzip
import itertools
import os
import re
import statistics
import sys


def median_range(values):
    """A list's median and range, or None for an empty one

    Arguments:
        values: the values
    """
    values = [value for value in values if value is not None]
    if not values:
        return None
    return statistics.median(values), min(values), max(values)


def disjoint(one, other):
    """Whether two ranges share no value

    Arguments:
        one: a median and its range
        other: another
    """
    return one[2] < other[1] or other[2] < one[1]


def read_dump(path):
    """Every thread line of a dump, by when it was read and its host

    Arguments:
        path: the dump, gzipped or not
    """
    opener = gzip.open if path.endswith(".gz") else open
    dumps = {}
    with opener(path, "rt", encoding="utf-8") as handle:
        for line in handle:
            fields = line.split()
            if len(fields) != 11:
                continue
            when, host, at, tid, comm, cpus = fields[:6]
            run, wait, slices, voluntary, involuntary = (int(value) for value in fields[6:])
            dumps.setdefault((when, host), {"at": float(at), "threads": {}})["threads"][int(tid)] = {
                "comm": comm,
                "cpus": cpus,
                "run": run,
                "wait": wait,
                "involuntary": involuntary,
            }
    return dumps


def single_cpu(cpus):
    """Whether a `Cpus_allowed_list` names one cpu

    Arguments:
        cpus: the list as /proc prints it
    """
    return re.fullmatch(r"\d+", cpus) is not None


def host_figures(start, end):
    """One host's figures over a capture, and where its shards' workers and blocking threads were

    Arguments:
        start: the host's dump at the capture's start
        end: the host's dump at its end
    """
    secs = end["at"] - start["at"]
    if secs <= 0:
        return {}, set(), set()
    # each thread's io-wq workers, by the tid the kernel names them after
    workers = {}
    for tid, thread in end["threads"].items():
        if thread["comm"].startswith("iou-wrk-"):
            owner = int(thread["comm"][len("iou-wrk-"):])
            workers.setdefault(owner, []).append(tid)
    # the shards: named by the pool, pinned to one cpu, with workers of their own
    shards = [tid for tid, thread in end["threads"].items()
              if thread["comm"].startswith("unnamed") and single_cpu(thread["cpus"]) and tid in workers
              and tid in start["threads"]]
    waits, switches = [], []
    for tid in shards:
        before, after = start["threads"][tid], end["threads"][tid]
        waits.append((after["wait"] - before["wait"]) / 1e6 / secs)
        switches.append((after["involuntary"] - before["involuntary"]) / secs)
    # the shards' workers' cpu, those there at both ends
    worker_ns = 0
    worker_cpus = set()
    blocking_cpus = set()
    for tid in shards:
        for worker in workers[tid]:
            worker_cpus.add(end["threads"][worker]["cpus"])
            if worker in start["threads"]:
                worker_ns += end["threads"][worker]["run"] - start["threads"][worker]["run"]
        # its blocking threads: its name, and no workers of their own
        name = end["threads"][tid]["comm"]
        for other, thread in end["threads"].items():
            if other != tid and thread["comm"] == name and other not in workers:
                blocking_cpus.add(thread["cpus"])
    figures = {}
    if shards:
        figures["shard run-queue wait ms/s, median"] = statistics.median(waits)
        figures["shard run-queue wait ms/s, worst"] = max(waits)
        figures["shard involuntary switches/s, median"] = statistics.median(switches)
        figures["shard io workers cpu ms/s"] = worker_ns / 1e6 / secs
    return figures, worker_cpus, blocking_cpus


def round_sides(root):
    """Each A/B round's side, from the `m23-r<n>-side.txt` beside its captures

    Arguments:
        root: the results directory
    """
    sides = {}
    folder = os.path.join(root, "m23")
    if not os.path.isdir(folder):
        return sides
    for name in os.listdir(folder):
        found = re.fullmatch(r"m23-r(\d+)-side\.txt", name)
        if found:
            with open(os.path.join(folder, name), encoding="utf-8") as handle:
                sides[int(found.group(1))] = handle.read().split()[1].rstrip(":")
    return sides


def captures(root):
    """Every capture's dump, its kind, its round and its side

    Arguments:
        root: the results directory
    """
    found = []
    rounds = round_sides(root)
    threads = os.path.join(root, "threads")
    if os.path.isdir(threads):
        for name in sorted(os.listdir(threads)):
            cell = re.fullmatch(r"cell-r(\d+)-([A-Z])-(\w+)-threads\.txt(\.gz)?", name)
            scan = re.fullmatch(r"m23-r(\d+)-(\w+)-threads\.txt(\.gz)?", name)
            if cell and cell.group(3) != "load":
                # the cell alone's capture is `cell`, its restart capture `cell restart`
                kind = "cell" if cell.group(3) == "cell" else f"cell {cell.group(3)}"
                found.append((kind, int(cell.group(1)), cell.group(2), os.path.join(threads, name)))
            elif scan and scan.group(2) != "load":
                round_ = int(scan.group(1))
                found.append((scan.group(2), round_, rounds.get(round_, "?"), os.path.join(threads, name)))
    mixed = os.path.join(root, "mixed")
    if os.path.isdir(mixed):
        for name in sorted(os.listdir(mixed)):
            matched = re.fullmatch(r"mixed-r(\d+)-([A-Z])", name)
            for file in ("threads.txt.gz", "threads.txt"):
                path = os.path.join(mixed, name, file)
                if matched and os.path.exists(path):
                    found.append(("mixed", int(matched.group(1)), matched.group(2), path))
                    break
    return found


def main(root):
    """Print the report for one results directory

    Arguments:
        root: where `fetch` put the run's results
    """
    rows = []
    placements = {}
    for kind, round_, side, path in captures(root):
        dumps = read_dump(path)
        figures = {}
        for (when, host), dump in dumps.items():
            if when != "start" or ("end", host) not in dumps:
                continue
            host_values, worker_cpus, blocking_cpus = host_figures(dump, dumps[("end", host)])
            for name, value in host_values.items():
                figures[f"{kind} {name} {host}"] = value
            place = placements.setdefault((side, host), (set(), set()))
            place[0].update(worker_cpus)
            place[1].update(blocking_cpus)
        rows.append((kind, round_, side, figures))
    if not rows:
        sys.exit(f"no thread dumps under {root}")
    # where each side put its shards' workers and blocking threads
    print("### Where each side's shards' io_uring workers and blocking threads ran\n")
    print("| Side | Host | Workers' cpus | Blocking threads' cpus |")
    print("| --- | --- | --- | --- |")
    for (side, host), (workers, blocking) in sorted(placements.items()):
        print(f"| {side} | {host} | {', '.join(sorted(workers)) or '-'} | {', '.join(sorted(blocking)) or '-'} |")
    # every capture
    names = sorted({name for _, _, _, figures in rows for name in figures})
    fmt = lambda value: "-" if value is None else f"{value:.4g}"
    print("\n### Every capture\n")
    for kind in sorted({row[0] for row in rows}):
        kind_names = [name for name in names if name.startswith(f"{kind} ")]
        print(f"#### {kind}\n")
        print("| Round | Side | " + " | ".join(name[len(kind) + 1:] for name in kind_names) + " |")
        print("| --- | --- | " + " | ".join("---" for _ in kind_names) + " |")
        for row_kind, round_, side, figures in sorted(rows, key=lambda row: (row[0], row[1])):
            if row_kind == kind:
                print(f"| {round_} | {side} | " + " | ".join(fmt(figures.get(name)) for name in kind_names) + " |")
        print()
    # every pair of sides
    sides = sorted({side for _, _, side, _ in rows if side != "?"})
    for first, second in itertools.combinations(sides, 2):
        print(f"### Side {first} against side {second}\n")
        print(f"| Figure | {first}, median [range] | {second}, median [range] | {second}/{first} | Disjoint |")
        print("| --- | --- | --- | --- | --- |")
        for name in names:
            one = median_range([figures.get(name) for _, _, side, figures in rows if side == first])
            other = median_range([figures.get(name) for _, _, side, figures in rows if side == second])
            if one is None or other is None:
                continue
            ratio = other[0] / one[0] if one[0] else None
            print(f"| {name} | {one[0]:.4g} [{one[1]:.4g}, {one[2]:.4g}] | {other[0]:.4g} [{other[1]:.4g}, {other[2]:.4g}] | "
                  f"{'-' if ratio is None else f'{ratio:.3f}'} | {'yes' if disjoint(one, other) else 'no'} |")
        print()


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit("usage: o147-threads-report.py <out>")
    main(sys.argv[1])
