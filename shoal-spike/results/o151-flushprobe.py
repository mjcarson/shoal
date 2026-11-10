#!/usr/bin/env python3
"""O151's probe: whether one flush a device covering several writers' batches commits more than each
writer's own sync, on a lab host's 970 EVO in the state a loaded cell leaves it in.

O151 (docs/src/appendix/optimizations.md) found a Zen1 node's WAL syncs bound by its 970 EVO's flushes
once the drive is loaded: five shards' writers flushing for themselves, 2.83 ms a flush, where one flush
would cover the same writes. F60 built a shared flush and withdrew it, under a load the WAL did not bind.
This asks the question again where it binds, before anything is built: WRITERS processes, each pinned to
a cpu of its own, write BYTES at a time and make each write durable, as fast as they can, three ways:

  buffered  appends to a growing file through the page cache and its own `fdatasync`, a fresh file each
            10 MiB, the oldest removed: what each shard's WAL does today;
  direct    `O_DIRECT` overwrites of the whole blocks a batch touches, the block it ended in rewritten,
            into two files of 10 MiB each written and synced before the run, and its own `fdatasync`;
  shared    the same writes, made durable by one flusher process's `fdatasync` of a file of its own that
            began after the write completed, one flush in flight at a time: F60's `shared` mode. The
            flusher rewrites its file's one block before each sync, so a filesystem that skips the device
            flush for a file nothing changed (ext4 may; XFS does not) still flushes it.

A way whose measured window counted no flush on the device while it committed made nothing durable, or
--device names another device than the directory's: its figures say so (`no_flushes`).

Each way is run WARM seconds before it is measured, past the drive's change of flush about 75 s into
synced writes (docs/src/appendix/resolved/the-cells-fall-is-the-drives.md), then MEASURE seconds, with the
whole NVMe's flushes counted around the measured window from /proc/diskstats. Commits a second, every
writer's together, and each commit's time from its write's start to its durability, are printed and
written as json. The ways rotate their order by round. Runs on the host, as its user; o151-lab.sh copies
it there, stops the host's node and sets its governor around it, and puts both back.

    python3 -I o151-flushprobe.py --dir /xfs/o151 --out <json> [--round N] [--writers 5] [--bytes 8192]

Since O147 (2026-11-10) `--ways` runs some of the ways alone, and an entry of `--cpus` may name a set of cpus
a writer may run on, `0+1`: five writers on `0+1,0+1,0+1,0+1,0+1` sync from two cpus, and so through two of
the drive's hardware queues, where `2,3,4,5,6` syncs each from its own, as a node's shards' io_uring workers
do on their executors' cpus and off them (o147-lab.sh).
"""

import argparse
import json
import mmap
import multiprocessing
import os
import statistics
import sys
import time

# a direct write's alignment and the files' blocks
ALIGN = 4096
# a segment's length, the WAL's default
SEGMENT = 10 << 20


def nvme_flushes(device):
    """The flushes the whole NVMe has completed, its 18th stat (since kernel 5.5)

    Arguments:
        device: the whole device's name, as nvme0n1
    """
    with open("/proc/diskstats", encoding="utf-8") as handle:
        for line in handle:
            fields = line.split()
            if len(fields) > 18 and fields[2] == device:
                return int(fields[18])
    raise SystemExit(f"no {device} in /proc/diskstats")


def prepared(path, length):
    """A file of a length written whole and synced, with its directory, so every write after it lands in
    a written extent and changes no metadata

    Arguments:
        path: the file
        length: its length
    """
    with open(path, "wb") as handle:
        block = b"\0" * (1 << 20)
        written = 0
        while written < length:
            handle.write(block[: min(len(block), length - written)])
            written += min(len(block), length - written)
        handle.flush()
        os.fsync(handle.fileno())
    directory = os.open(os.path.dirname(path), os.O_RDONLY)
    os.fsync(directory)
    os.close(directory)


def writer(way, index, cpu, args, start_at, measure_at, end_at, flush, results):
    """One writer: write and make durable as fast as it can, its commits after measure_at counted

    Arguments:
        way: buffered, direct or shared
        index: its number
        cpu: the cpus it is pinned to, a set
        args: the probe's arguments
        start_at: when to begin, by the monotonic clock
        measure_at: from when its commits count
        end_at: when to stop
        flush: the shared flusher's condition and counters, for the shared way
        results: where its counts go
    """
    os.sched_setaffinity(0, cpu)
    size = args.bytes
    latencies = []
    if way == "buffered":
        # a growing file through the page cache, a fresh one each segment, the oldest removed
        number = 0
        path = os.path.join(args.dir, f"w{index}-{number}.seg")
        fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_TRUNC, 0o644)
        offset = 0
        payload = os.urandom(size)
        older = None
    else:
        # two files written whole before the run, overwritten in turn, the whole blocks a batch touches
        paths = [os.path.join(args.dir, f"w{index}-{n}.seg") for n in (0, 1)]
        fds = [os.open(path, os.O_RDWR | os.O_DIRECT) for path in paths]
        current = 0
        fd = fds[current]
        offset = 0
        # an aligned buffer of the most blocks a batch can touch
        span = ((size + 2 * ALIGN - 1) // ALIGN) * ALIGN
        buffer = mmap.mmap(-1, span)
        buffer.write(os.urandom(span))
    while time.monotonic() < start_at:
        time.sleep(0.001)
    while True:
        began = time.monotonic()
        if began >= end_at:
            break
        if way == "buffered":
            if offset + size > SEGMENT:
                # a rotation: the next file made, the one before last removed
                os.close(fd)
                if older is not None:
                    os.unlink(older)
                older = path
                number += 1
                path = os.path.join(args.dir, f"w{index}-{number}.seg")
                fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_TRUNC, 0o644)
                offset = 0
            os.pwrite(fd, payload, offset)
            offset += size
            os.fdatasync(fd)
        else:
            if offset + size > SEGMENT:
                current = 1 - current
                fd = fds[current]
                offset = 0
            # the whole blocks from the one the last batch ended in to the one this ends in
            low = (offset // ALIGN) * ALIGN
            high = ((offset + size + ALIGN - 1) // ALIGN) * ALIGN
            os.pwritev(fd, [memoryview(buffer)[: high - low]], low)
            offset += size
            if way == "direct":
                os.fdatasync(fd)
            else:
                # durable once a flush that began after this write completed is done
                condition, requested, started, done = flush
                with condition:
                    needed = started.value + 1
                    requested.value += 1
                    condition.notify_all()
                    condition.wait_for(lambda: done.value >= needed)
        ended = time.monotonic()
        if began >= measure_at:
            latencies.append(ended - began)
    results.put((index, latencies))


def flusher(cpu, args, end_at, flush):
    """The shared way's one flusher: a flush of its own file whenever a writer waits, one at a time

    Arguments:
        cpu: the cpu it is pinned to
        args: the probe's arguments
        end_at: when to stop
        flush: the condition and counters it shares with the writers
    """
    os.sched_setaffinity(0, {cpu})
    condition, requested, started, done = flush
    fd = os.open(os.path.join(args.dir, "flush.file"), os.O_RDWR | os.O_DIRECT)
    block = mmap.mmap(-1, ALIGN)
    served = 0
    while time.monotonic() < end_at + 1:
        with condition:
            if not condition.wait_for(lambda: requested.value > served, timeout=0.05):
                continue
            served = requested.value
            started.value += 1
            number = started.value
        # its block rewritten in place, a written extent, then synced: a flush of the device whatever the
        # filesystem makes of a file nothing changed
        os.pwritev(fd, [memoryview(block)], 0)
        os.fdatasync(fd)
        with condition:
            done.value = number
            condition.notify_all()


def run_way(way, args):
    """One way, warmed and measured: commits a second, their times and the device's flushes

    Arguments:
        way: buffered, direct or shared
        args: the probe's arguments
    """
    # its files, written before the clock starts for the ways that overwrite them
    for name in os.listdir(args.dir):
        os.unlink(os.path.join(args.dir, name))
    if way != "buffered":
        for index in range(args.writers):
            for number in (0, 1):
                prepared(os.path.join(args.dir, f"w{index}-{number}.seg"), SEGMENT)
        prepared(os.path.join(args.dir, "flush.file"), ALIGN)
    cpus = args.cpus[: args.writers]
    context = multiprocessing.get_context("fork")
    results = context.Queue()
    flush = (context.Condition(), context.Value("q", 0, lock=False), context.Value("q", 0, lock=False),
             context.Value("q", 0, lock=False))
    start_at = time.monotonic() + 1
    measure_at = start_at + args.warm
    end_at = measure_at + args.measure
    processes = [context.Process(target=writer, args=(way, index, cpu, args, start_at, measure_at, end_at, flush, results))
                 for index, cpu in enumerate(cpus)]
    if way == "shared":
        processes.append(context.Process(target=flusher, args=(args.flusher_cpu, args, end_at, flush)))
    for process in processes:
        process.start()
    # the device's flushes around the measured window
    while time.monotonic() < measure_at:
        time.sleep(0.01)
    flushes_before = nvme_flushes(args.device)
    while time.monotonic() < end_at:
        time.sleep(0.01)
    flushes_after = nvme_flushes(args.device)
    latencies = []
    for _ in cpus:
        _, mine = results.get()
        latencies.extend(mine)
    for process in processes:
        process.join()
    latencies.sort()
    pick = lambda share: latencies[min(len(latencies) - 1, int(share * len(latencies)))] * 1000 if latencies else None
    flushed = flushes_after - flushes_before
    return {
        "way": way,
        "commits_per_sec": len(latencies) / args.measure,
        "flushes_per_sec": flushed / args.measure,
        # a way that committed with no flush on the device made nothing durable, or the device is another
        "no_flushes": bool(latencies) and flushed == 0,
        "p50_ms": pick(0.5),
        "p99_ms": pick(0.99),
        "mean_ms": statistics.mean(latencies) * 1000 if latencies else None,
    }


def main():
    """Run every way once, in this round's order, and write what each did"""
    parser = argparse.ArgumentParser(description="O151's flush probe")
    parser.add_argument("--dir", required=True)
    parser.add_argument("--out", required=True)
    parser.add_argument("--round", type=int, default=1)
    parser.add_argument("--writers", type=int, default=5)
    parser.add_argument("--bytes", type=int, default=8192)
    parser.add_argument("--warm", type=float, default=100.0)
    parser.add_argument("--measure", type=float, default=60.0)
    parser.add_argument("--device", default="nvme0n1")
    parser.add_argument("--cpus", default="1,2,3,4,5")
    parser.add_argument("--ways", default="buffered,direct,shared")
    parser.add_argument("--flusher-cpu", type=int, default=6)
    args = parser.parse_args()
    # each writer's cpus, one or a set joined by `+` (O147)
    args.cpus = [{int(cpu) for cpu in entry.split("+")} for entry in args.cpus.split(",")]
    ways = [way for way in args.ways.split(",") if way]
    for way in ways:
        if way not in ("buffered", "direct", "shared"):
            sys.exit(f"no way {way}: buffered, direct or shared")
    # the order rotates by round, so no way is always the first after a rest
    shift = (args.round - 1) % len(ways)
    order = ways[shift:] + ways[:shift]
    figures = []
    for way in order:
        figures.append(run_way(way, args))
        print(json.dumps(figures[-1]), flush=True)
    for name in os.listdir(args.dir):
        os.unlink(os.path.join(args.dir, name))
    # the drive's own say on its cache: one that writes through is sent no flush at all
    with open(f"/sys/block/{args.device}/queue/write_cache", encoding="utf-8") as handle:
        write_cache = handle.read().strip()
    with open(args.out, "w", encoding="utf-8") as handle:
        json.dump({"round": args.round, "writers": args.writers, "bytes": args.bytes, "warm": args.warm,
                   "measure": args.measure, "host": os.uname().nodename, "device": args.device,
                   "cpus": [sorted(cpus) for cpus in args.cpus[: args.writers]],
                   "write_cache": write_cache, "ways": figures}, handle, indent=1)


if __name__ == "__main__":
    main()
