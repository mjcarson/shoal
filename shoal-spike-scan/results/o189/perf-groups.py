#!/usr/bin/env python3
"""O189's profile of side A: where a scan's shard thread spends its cycles, its merges and wave readers taken apart.

Reads a profile `perf.sh` wrote, a whole run of `what_a_merge_costs` under
`perf record -C 8 -e cycles -F 1000 --call-graph fp -k mono`, user and kernel cycles both, and the run's JSON lines,
each of which names its table, its state, its way and its start and end on the monotonic clock perf stamped the samples
with. Every sample of a node's shard (an executor glommio names `unnamed-<n>`) is put in the run its time falls in, so
the tables and states are read apart, and in the part of a scan it fell in, by the first marker its stack names from its
leaf up: an encode step, a capture, a page's task, a wave's reader, a page's merge, the connection's writer, the
reactor, or anything else. A sample whose leaf is the kernel's is counted as the kernel's within its part.

Then, for each table and state:

- the merge's user samples split by what they were doing, the first group a frame names from the leaf up, up to the
  merge's own frame: the archive map's cursor, the encode step's round trip, the fold and its validation, the clock,
  the allocator, copies, drops, the walk's setup and end, or the merge's own state machine;
- the readers' user samples split the same way by the readers' groups;
- every kernel sample of the shard's thread split by the first kernel group its kernel frames name from the leaf up.

Usage: python3 -I perf-groups.py <profile> <runs> [<runs before the profile's, for its labels>]
`PERF` names the perf command, `sudo -n perf` to read a profile perf recorded as root with its kernel's symbols;
perf script is passed `-f`, since root reads a profile only its owner's otherwise.
"""

import bisect
import collections
import json
import os
import re
import subprocess
import sys

# libc's exported symbols, which name the bare addresses of its internals (malloc's statics among them)
LIBC = "/usr/lib/x86_64-linux-gnu/libc.so.6"

# the part of a scan a sample fell in, by the first of these its stack names from its leaf up; a wave's reader is a
# task of its own, so its frames never name the merge's, and the merge's are looked for after the reader's
PARTS = [
    ("encode", re.compile(r"encode_step")),
    ("capture", re.compile(r"read_page|capture_now|capture_ahead|walk_tablet")),
    ("task", re.compile(r"walk::rows::encode|scan_rows|walk::aggregate|PageTask|page_task")),
    ("reader", re.compile(r"read_wave|read_one|reads::read_run|WaveRead|read_run_shared|read_record_shared")),
    ("merge", re.compile(r"PendingWalk")),
    ("writer", re.compile(r"write_replies|write_whole|ConnShared|write_relay|writer")),
    ("reactor", re.compile(r"glommio::sys::|glommio::reactor|Reactor>::|SleepableRing|UringQueue|uring::")),
]

# what a merge's user sample was doing, the first group any frame from the leaf up names
MERGE_GROUPS = [
    ("clock", re.compile(r"clock_gettime|\[vdso\]|thread_cpu_ns|poll_timed|PolledCpu|CountedCpu|Instant")),
    ("allocator", re.compile(r"malloc|_int_free|_int_realloc|cfree|libc:free|realloc|tcache|mi_|__rust_alloc|__rust_dealloc|__rust_realloc|alloc::alloc|raw_vec|RawVec|do_reserve")),
    ("copy", re.compile(r"memcpy|memmove|copy_from_slice|copy_nonoverlapping|libc:mem")),
    ("map cursor", re.compile(r"index::Scan|MergeCursor|ArchivedWalk|PageView|PageReads>::head|PageReads>::pop|reads::Ahead|ChainEntry|index::Source|PageMapReads|next_with")),
    ("validation", re.compile(r"bytecheck|CheckBytes|check_bytes|Validator|validate|RecordBytes>::check|Look>::archived|Kept|from_utf8|is_ascii|count_walk_validated")),
    ("fold", re.compile(r"walk_fold|fold_apart|fold_records|archived_partition|ChainRead|WalkFold|fold")),
    ("encode round trip", re.compile(r"encode_in_steps|ask_step|encode_planned|take_encoded|batch_keys|oneshot|EncodeAsk|kanal|Encoder")),
    ("waves", re.compile(r"plan_reads|wait_front|PageReads|reads::|spawn_local|mpsc")),
    ("hand-out", re.compile(r"WalkedPartition|walk::whole|Vec<.*>::remove|partitions::RecordBytes|Captured")),
    ("drop", re.compile(r"drop_in_place|drop_glue|Drop>::drop")),
    ("pace", re.compile(r"PagePace|TablePace|PageWatch|progressed|abandoned|Steps>::take|yield_if_needed")),
    ("walk's setup and end", re.compile(r"PendingWalk>::ended|PendingWalk>::short|map_pace_beside|PendingWalk>::new")),
]

# what a reader's user sample was doing
READER_GROUPS = [
    ("clock", re.compile(r"clock_gettime|\[vdso\]|thread_cpu_ns|poll_timed|CountedCpu|Instant")),
    ("checksum", re.compile(r"gxhash|verified_range|record_checksum|checksum|aesenc|compress")),
    ("allocator", re.compile(r"malloc|_int_free|_int_realloc|cfree|libc:free|realloc|tcache|mi_|__rust_alloc|__rust_dealloc|alloc::alloc|raw_vec|RawVec|OwnedDmaBuffer|do_reserve")),
    ("copy", re.compile(r"memcpy|memmove|copy_from_slice|copy_nonoverlapping|libc:mem|aligned")),
    ("pace and places", re.compile(r"PagePace|TablePace|Ceiling|Turns|turns|place|start_read|end_read|ScanRead|Busy|take|Mutex|futex|lock")),
    ("io", re.compile(r"read_into_at|DmaFile|Source|uring|read_heap|get_archive|read_run_shared|read_record_shared")),
    ("channel", re.compile(r"mpsc|unbounded_send|Waker|wake")),
    ("drop", re.compile(r"drop_in_place|drop_glue|Drop>::drop")),
]

# what a kernel sample was doing, the first group a kernel frame names from the leaf up
KERNEL_GROUPS = [
    ("clock syscall", re.compile(r"posix_cpu|cpu_clock_sample|thread_group_cputime|task_sched_runtime|clock_gettime|do_clock|posix_ktime|update_curr")),
    ("page faults", re.compile(r"page_fault|handle_mm_fault|do_anonymous|do_fault|clear_page|folio")),
    ("io_uring submit", re.compile(r"io_submit_sqes|io_issue_sqe|io_read|io_import|iomap|xfs_|blkdev|submit_bio|blk_mq_submit|nvme_queue_rq|nvme_setup|dio|bio_|io_init_req|io_rw")),
    ("io_uring reap and wake", re.compile(r"io_cqring|io_req_|io_poll|io_do_iopoll|nvme_poll|blk_mq_complete|nvme_irq|nvme_pci_complete|io_complete|blk_complete|io_uring_cqe|tctx_task_work|task_work")),
    ("timers", re.compile(r"hrtimer|timerfd|timer|tick_")),
    ("sleep and wake", re.compile(r"schedule|__switch_to|finish_task_switch|try_to_wake|pick_next|dequeue|enqueue|futex|io_cqring_wait|cpuidle|do_idle|mwait|poll_idle")),
    ("io_uring enter", re.compile(r"io_uring_enter|__do_sys_io_uring_enter|io_uring")),
    ("interrupts", re.compile(r"irq|apic|softirq|__sysvec|common_interrupt")),
    ("syscall entry and exit", re.compile(r"entry_SYSCALL|syscall_exit|do_syscall|syscall_return|exit_to_user")),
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
    """A bare libc address's name, by its offset in libc, as O188's perf-groups.py names it.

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
    """Each sample on the profiled cpu: its thread's name, its time, its period, and its frames leaf first, each a
    (name, whether it is the kernel's) pair.

    Arguments:
        path: the profile
        addresses: libc's exported addresses, sorted
        names: their names
    """
    perf = os.environ.get("PERF", "perf").split()
    proc = subprocess.Popen(
        perf + ["script", "-f", "-i", str(path), "-F", "comm,time,period,ip,sym,dsoff"],
        stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True,
    )
    head = re.compile(r"^(.+?)\s+(\d+\.\d+):\s+(\d+)\s*$")
    frame = re.compile(r"^\s+([0-9a-f]+)\s+(.*?)\s+\(([^()+]*)(?:\+0x([0-9a-f]+))?\)\s*$")
    current = None
    for line in proc.stdout:
        line = line.rstrip("\n")
        started = head.match(line)
        if started:
            if current:
                yield current
            current = {
                "comm": started.group(1).strip(),
                "time": float(started.group(2)),
                "period": int(started.group(3)),
                "frames": [],
            }
            continue
        if current is None:
            continue
        framed = frame.match(line)
        if not framed:
            continue
        address, symbol, dso = framed.group(1), framed.group(2), framed.group(3)
        offset = int(framed.group(4), 16) if framed.group(4) else 0
        kernel = address.startswith("ffff") or "kernel" in dso
        # a bare libc address named by where it lies in libc
        if "libc" in dso and (symbol.startswith("[unknown]") or not symbol):
            symbol = libc_name(offset, addresses, names)
        elif "libc" in dso:
            symbol = f"libc:{symbol}"
        elif "vdso" in dso:
            symbol = f"[vdso] {symbol}"
        current["frames"].append((symbol, kernel))
    if current:
        yield current
    proc.wait()


def windows(paths):
    """Each run's window on the monotonic clock and its label, from the runs' JSON lines, sorted by start.

    Arguments:
        paths: the files of the runs' lines
    """
    runs = []
    for path in paths:
        for line in open(path):
            if not line.startswith("{"):
                continue
            run = json.loads(line)
            if "started_mono_ns" not in run:
                continue
            label = (run["body_bytes"], run["rows"], run["state"])
            runs.append((run["started_mono_ns"] / 1e9, run["ended_mono_ns"] / 1e9, label, run))
    runs.sort(key=lambda run: run[0])
    return runs


def window_of(time, runs, starts):
    """The run a sample's time fell in, or none.

    Arguments:
        time: the sample's time, in seconds on the monotonic clock
        runs: the runs' windows, sorted by start
        starts: their starts
    """
    at = bisect.bisect_right(starts, time) - 1
    if at >= 0 and runs[at][0] <= time <= runs[at][1]:
        return runs[at]
    return None


def group_of(frames, groups, stop):
    """The first group a user frame names from the leaf up, before the frame that names `stop`.

    Arguments:
        frames: the sample's frames, leaf first
        groups: the groups, in the order they are looked for
        stop: the marker of the part's own frame, past which no group is looked for
    """
    below = []
    for name, kernel in frames:
        if kernel:
            continue
        if stop.search(name):
            break
        below.append(name)
    for name in below:
        for group, pattern in groups:
            if pattern.search(name):
                return group, below[0] if below else "?"
    return None, below[0] if below else "?"


def main():
    """Print each table and state's shard cycles by part, user and kernel, and the merge's, readers' and kernel's
    groups."""
    addresses, names = libc_names()
    runs = windows(sys.argv[2:])
    starts = [run[0] for run in runs]
    # each label's figures: the cycles by part and mode, the merge's, readers' and kernel's groups, and the leaves
    parts = collections.defaultdict(collections.Counter)
    merge = collections.defaultdict(collections.Counter)
    merge_leaves = collections.defaultdict(collections.Counter)
    reader = collections.defaultdict(collections.Counter)
    reader_leaves = collections.defaultdict(collections.Counter)
    kernel = collections.defaultdict(collections.Counter)
    kernel_leaves = collections.defaultdict(collections.Counter)
    others = collections.defaultdict(collections.Counter)
    merge_marker = re.compile(r"PendingWalk")
    reader_marker = PARTS[3][1]
    for sample in samples(sys.argv[1], addresses, names):
        run = window_of(sample["time"], runs, starts)
        if run is None:
            continue
        label = run[2]
        # another thread on the shard's cpu, a kworker or the idle loop, is said apart
        if not sample["comm"].startswith("unnamed-"):
            others[label][sample["comm"]] += sample["period"]
            continue
        frames = sample["frames"]
        joined = " | ".join(name for name, _ in frames)
        part = next((name for name, marker in PARTS if marker.search(joined)), "other")
        in_kernel = bool(frames) and frames[0][1]
        parts[label][(part, "kernel" if in_kernel else "user")] += sample["period"]
        if in_kernel:
            # the kernel's frames, leaf first, the first a group names
            kernel_frames = [name for name, is_kernel in frames if is_kernel]
            group = next((g for name in kernel_frames for g, pattern in KERNEL_GROUPS if pattern.search(name)), "other")
            kernel[label][(part, group)] += sample["period"]
            kernel_leaves[label][f"{group}: {kernel_frames[0][:90]}"] += sample["period"]
            continue
        if part == "merge":
            group, leaf = group_of(frames, MERGE_GROUPS, merge_marker)
            # a sample whose leaf is the merge's own frame is its state machine's
            group = group or "the merge's own"
            merge[label][group] += sample["period"]
            merge_leaves[label][f"{group}: {leaf[:100]}"] += sample["period"]
        elif part == "reader":
            group, leaf = group_of(frames, READER_GROUPS, reader_marker)
            group = group or "the reader's own"
            reader[label][group] += sample["period"]
            reader_leaves[label][f"{group}: {leaf[:100]}"] += sample["period"]
    for label in sorted(parts):
        body, rows, state = label
        total = sum(parts[label].values())
        print(f"\n## {state}, items of {body} B, {rows:,} rows: the shard's cycles by part, {total / 1e9:.2f} G\n")
        print("| Part | User, M | Kernel, M | Share |")
        print("| --- | ---: | ---: | ---: |")
        by_part = collections.Counter()
        for (part, mode), cycles in parts[label].items():
            by_part[part] += cycles
        for part, cycles in by_part.most_common():
            user = parts[label][(part, "user")]
            kern = parts[label][(part, "kernel")]
            print(f"| {part} | {user / 1e6:.1f} | {kern / 1e6:.1f} | {cycles * 100 / total:.1f}% |")
        if others[label]:
            other = ", ".join(f"{comm} {cycles / 1e6:.1f} M" for comm, cycles in others[label].most_common(5))
            print(f"\nOther threads on the shard's cpu: {other}.")
        for title, groups, leaves in (
            ("The merge's user cycles", merge, merge_leaves),
            ("The readers' user cycles", reader, reader_leaves),
        ):
            spent = sum(groups[label].values())
            if not spent:
                continue
            print(f"\n### {title}, {spent / 1e6:.1f} M\n")
            print("| What it was doing | Cycles, M | Share |")
            print("| --- | ---: | ---: |")
            for group, cycles in groups[label].most_common():
                print(f"| {group} | {cycles / 1e6:.1f} | {cycles * 100 / spent:.1f}% |")
            print("\nTheir leaves, the most cycles first:\n")
            for name, cycles in leaves[label].most_common(15):
                print(f"- {cycles * 100 / spent:.1f}% `{name}`")
        spent = sum(kernel[label].values())
        if spent:
            print(f"\n### The shard thread's kernel cycles, {spent / 1e6:.1f} M\n")
            print("| Part | What the kernel was doing | Cycles, M | Share |")
            print("| --- | --- | ---: | ---: |")
            for (part, group), cycles in kernel[label].most_common(25):
                print(f"| {part} | {group} | {cycles / 1e6:.1f} | {cycles * 100 / spent:.1f}% |")
            print("\nTheir leaves, the most cycles first:\n")
            for name, cycles in kernel_leaves[label].most_common(15):
                print(f"- {cycles * 100 / spent:.1f}% `{name}`")


if __name__ == "__main__":
    main()
