#!/usr/bin/env python3
"""O206's placement: where a scan's shard thread spends its cycles in partitions against in rows, by part and group.

Reads a profile `profile.sh` wrote, a whole run of `what_a_body_in_partitions_costs` under
`perf record -C 8 -e cycles -F 4000 --call-graph fp -k mono`, user and kernel cycles both, and the run's JSON lines, each
of which names its row size, its state, its way and its start and end on the monotonic clock perf stamped the samples
with. Every sample of a node's shard (an executor glommio names `unnamed-<n>`) is put in the run its time falls in, and
in the part of a scan it fell in, by the first marker its stack names in `PARTS` order: the connection's writer, a
page's answer made into its range, an encode step, a capture, a page's task, a wave's reader, a page's merge, the
reactor, or anything else. A sample whose leaf is the kernel's is counted as the kernel's within its part.

Each part's cycles are then split by group: a user sample by the first group a frame names from its leaf up, a kernel
sample by the first kernel group its kernel frames name from the leaf up. A group's figure is in ns a row: its share
of the way's shard cycles times the shard thread's cpu a row its runs measured (`shards_cpu_ns` over `rows`, under
perf), so the groups of a way sum to its shard's cpu a row.

It prints, for each row size and state, every part and group's ns a row in rows at the largest page, in partitions at
the largest page and at the default, and partitions' largest less rows', the most first, then each way's leaves.

Usage: python3 -I perf-groups.py <profile> <runs>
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

# the ways this compares, in the order printed
WAYS = ["rows, max page", "partitions, max page", "partitions, default page"]

# the part of a scan a sample fell in, by the first of these its stack names anywhere, in this order: the writer and
# the answer's range first, since a range's drop or a body's building may run under any task that holds them
PARTS = [
    ("writer", re.compile(r"write_stream_frame|write_all_slices|write_whole|write_replies|write_relay|ConnShared|OutStream|Outbox|outbox")),
    ("answer", re.compile(r"scan_reply|into_range|range_of|gaps_of|partition_body|PartitionBody|RowsBody|rows_body")),
    ("encode", re.compile(r"encode_step")),
    ("capture", re.compile(r"read_page|capture_now|capture_ahead|walk_tablet")),
    ("task", re.compile(r"walk::rows::encode|scan_rows|walk::aggregate|PageTask|page_task")),
    ("reader", re.compile(r"read_wave|read_one|reads::read_run|WaveRead|read_run_shared|read_record_shared")),
    ("merge", re.compile(r"PendingWalk")),
    ("reactor", re.compile(r"glommio::sys::|glommio::reactor|Reactor>::|SleepableRing|UringQueue|uring::")),
]

# what a user sample was doing, the first group any frame from the leaf up names, up to its part's own frame
USER_GROUPS = [
    ("clock", re.compile(r"clock_gettime|\[vdso\]|thread_cpu_ns|poll_timed|PolledCpu|CountedCpu|Instant")),
    ("allocator", re.compile(r"malloc|_int_free|_int_realloc|cfree|libc:free|realloc|tcache|mi_|__rust_alloc|__rust_dealloc|__rust_realloc|alloc::alloc|raw_vec|RawVec|do_reserve|StepCopy>::with_room|KeptCopies")),
    ("refcounts", re.compile(r"bytes::bytes::|shared_clone|shared_drop|promotable|Bytes>::slice|Bytes as core::clone|Arc<.*>::drop_slow|fetch_sub|fetch_add")),
    ("drop", re.compile(r"drop_in_place|drop_glue|Drop>::drop")),
    ("copy", re.compile(r"memcpy|memmove|copy_from_slice|copy_nonoverlapping|libc:mem|aligned")),
    ("the range's window", re.compile(r"RangeParts>::window|window_from|range::Slices|Scan<|SkipWhile|TakeWhile|FlatMap|Flatten")),
    ("the slices' vector", re.compile(r"IoSlice|SpecFromIter|from_iter|SpecExtend|extend_trusted|collect")),
    ("advance", re.compile(r"advance_slices")),
    ("the send's call", re.compile(r"sendmsg|yolo_send|poll_write_vectored|write_vectored|WriteVectored")),
    ("encoding", re.compile(r"rkyv|Serialize|serialize|Archive|StepSerializer|encode")),
    ("heads and gaps", re.compile(r"ChunkHead|gaps_of|range_of|padding_of|push_bytes")),
]

# what a kernel sample was doing, the first group a kernel frame names from the leaf up
KERNEL_GROUPS = [
    ("copy from user", re.compile(r"copy_from_iter|copy_user|__copy_user_nocache|rep_movs|copy_from_user|skb_copy_to_page|skb_do_copy_data|copyin|_copy_from")),
    ("iovec import", re.compile(r"import_iovec|iovec_from_user|copy_iovec|__import_iovec|iov_iter_init|copy_msghdr|sendmsg_copy_msghdr")),
    ("skb free", re.compile(r"kfree_skb|skb_release|__kfree_skb|consume_skb|napi_consume|skb_free_head|__sk_mem_reduce|sk_mem_uncharge")),
    ("loopback receive", re.compile(r"net_rx_action|process_backlog|__netif_receive|netif_receive|ip_rcv|ip_local_deliver|tcp_v4_rcv|tcp_v4_do_rcv|tcp_rcv_established|tcp_data_queue|tcp_ack|tcp_clean_rtx|tcp_event_data_recv|sock_def_readable|ep_poll_callback|__wake_up|try_to_wake_up|tcp_queue_rcv|skb_try_coalesce|tcp_try_coalesce|tcp_add_backlog|__tcp_ack_snd_check|tcp_send_ack|__release_sock|tcp_release_cb")),
    ("transmit", re.compile(r"tcp_write_xmit|__tcp_transmit_skb|tcp_transmit_skb|ip_queue_xmit|__ip_queue_xmit|ip_output|ip_finish_output|dev_queue_xmit|loopback_xmit|dev_hard_start_xmit|neigh_|__tcp_push_pending|tcp_push|tcp_rate|tcp_options|skb_clone|__skb_clone")),
    ("skb and page alloc", re.compile(r"alloc_skb|__alloc_skb|kmalloc|kmem_cache|sk_page_frag_refill|skb_page_frag_refill|alloc_pages|__alloc_pages|sk_stream_alloc|tcp_stream_alloc|sk_mem_charge|__sk_mem_schedule|mem_cgroup")),
    ("tcp send", re.compile(r"tcp_sendmsg|sk_stream|tcp_skb_entail|tcp_build_frag|tcp_send_mss|tcp_current_mss|lock_sock|release_sock|tcp_mark_push|tcp_tx_timestamp")),
    ("page faults", re.compile(r"page_fault|handle_mm_fault|do_anonymous|do_fault|clear_page|folio")),
    ("madvise", re.compile(r"madvise|zap_|unmap_page|tlb_|free_pages|release_pages|free_unref")),
    ("clock syscall", re.compile(r"posix_cpu|cpu_clock_sample|thread_group_cputime|task_sched_runtime|clock_gettime|do_clock|posix_ktime|update_curr")),
    ("io_uring", re.compile(r"io_uring|io_submit_sqes|io_issue_sqe|io_cqring|io_req_|io_poll|tctx_task_work|task_work|xfs_|blk_|nvme_|iomap|bio_")),
    ("timers", re.compile(r"hrtimer|timerfd|timer|tick_")),
    ("sleep and wake", re.compile(r"schedule|__switch_to|finish_task_switch|pick_next|dequeue|enqueue|futex|cpuidle|do_idle|mwait|poll_idle")),
    ("interrupts", re.compile(r"irq|apic|softirq|__sysvec|common_interrupt")),
    ("syscall entry and exit", re.compile(r"entry_SYSCALL|syscall_exit|do_syscall|syscall_return|exit_to_user|__x64_sys|__sys_sendmsg|___sys_sendmsg|____sys_sendmsg|sock_sendmsg|security_socket|inet_sendmsg|fdget|fput")),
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
        kernel = address.startswith("ffff") or "kernel" in dso or "kcore" in dso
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


def windows(path):
    """Each run's window on the monotonic clock, its label and its line, from the runs' JSON lines, sorted by start.

    Arguments:
        path: the file of the runs' lines
    """
    runs = []
    for line in open(path):
        if not line.startswith("{"):
            continue
        run = json.loads(line)
        if "started_mono_ns" not in run:
            continue
        label = (run["body_bytes"], run["state"], run["way"])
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


def user_group(frames, stop):
    """The first group a user frame names from the leaf up, before the frame that names its part, and the leaf.

    Arguments:
        frames: the sample's frames, leaf first
        stop: the marker of the part's own frame, past which no group is looked for
    """
    below = []
    for name, kernel in frames:
        if kernel:
            continue
        if stop is not None and stop.search(name):
            break
        below.append(name)
    leaf = below[0] if below else "?"
    for name in below:
        for group, pattern in USER_GROUPS:
            if pattern.search(name):
                return group, leaf
    return "the part's own", leaf


def kernel_group(frames):
    """The first kernel group a kernel frame names from the leaf up, and the leaf.

    Arguments:
        frames: the sample's frames, leaf first
    """
    kernel_frames = [name for name, is_kernel in frames if is_kernel]
    leaf = kernel_frames[0] if kernel_frames else "?"
    for name in kernel_frames:
        for group, pattern in KERNEL_GROUPS:
            if pattern.search(name):
                return group, leaf
    return "other", leaf


def main():
    """Print each row size and state's shard ns a row by part and group, way against way, and their leaves."""
    addresses, names = libc_names()
    runs = windows(sys.argv[2])
    starts = [run[0] for run in runs]
    # each label's cycles by (part, mode, group), its leaves, and its runs' measured cpu and rows
    cycles = collections.defaultdict(collections.Counter)
    leaves = collections.defaultdict(collections.Counter)
    others = collections.defaultdict(collections.Counter)
    measured = collections.defaultdict(lambda: [0, 0])
    for start, end, label, run in runs:
        measured[label][0] += run["shards_cpu_ns"]
        measured[label][1] += run["rows"]
    markers = dict(PARTS)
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
        if in_kernel:
            group, leaf = kernel_group(frames)
            mode = "kernel"
        else:
            group, leaf = user_group(frames, markers.get(part))
            mode = "user"
        cycles[label][(part, mode, group)] += sample["period"]
        leaves[label][f"{part}, {mode}, {group}: {leaf[:110]}"] += sample["period"]
    # each label's ns a row a cycle: its runs' measured shard cpu a row over its sampled cycles
    scale = {}
    for label, counted in cycles.items():
        total = sum(counted.values())
        cpu, rows = measured[label]
        scale[label] = (cpu / rows) / total if total and rows else 0.0
    for body in sorted({label[0] for label in cycles}, reverse=True):
        for state in ("resident", "archived"):
            labels = {way: (body, state, way) for way in WAYS if (body, state, way) in cycles}
            if not labels:
                continue
            print(f"\n## {state}, rows of {body} B: the shard's cpu, ns a row, by part and group\n")
            totals = {way: measured[label][0] / measured[label][1] for way, label in labels.items()}
            print("| Way | " + " | ".join(labels) + " |")
            print("| --- |" + " ---: |" * len(labels))
            print("| shard's cpu a row, under perf | " + " | ".join(f"{totals[way]:.1f}" for way in labels) + " |")
            # every (part, mode, group) any way spent in, its ns a row each way, largest difference first
            keys = set()
            for label in labels.values():
                keys.update(cycles[label])
            figure = {
                key: {way: cycles[label][key] * scale[label] for way, label in labels.items()} for key in keys
            }
            rows_way, parts_way = "rows, max page", "partitions, max page"
            order = sorted(
                keys,
                key=lambda key: -abs(figure[key].get(parts_way, 0.0) - figure[key].get(rows_way, 0.0)),
            )
            print("\n| Part | Mode | Group | " + " | ".join(labels) + " | partitions max less rows |")
            print("| --- | --- | --- |" + " ---: |" * (len(labels) + 1))
            for key in order:
                values = figure[key]
                if max(values.values()) < 2.0:
                    continue
                difference = values.get(parts_way, 0.0) - values.get(rows_way, 0.0)
                cells = " | ".join(f"{values.get(way, 0.0):.1f}" for way in labels)
                print(f"| {key[0]} | {key[1]} | {key[2]} | {cells} | {difference:+.1f} |")
            # each part's sum, every mode and group
            print("\n| Part | " + " | ".join(labels) + " | partitions max less rows |")
            print("| --- |" + " ---: |" * (len(labels) + 1))
            by_part = collections.defaultdict(lambda: collections.Counter())
            for key, values in figure.items():
                for way, value in values.items():
                    by_part[key[0]][way] += value
            for part, values in sorted(by_part.items(), key=lambda item: -item[1].get(parts_way, 0.0)):
                difference = values.get(parts_way, 0.0) - values.get(rows_way, 0.0)
                cells = " | ".join(f"{values.get(way, 0.0):.1f}" for way in labels)
                print(f"| {part} | {cells} | {difference:+.1f} |")
            for way, label in labels.items():
                if way == "partitions, default page":
                    continue
                print(f"\n### {state}, {body} B, {way}: its leaves, ns a row, the most first\n")
                for name, spent in leaves[label].most_common(30):
                    print(f"- {spent * scale[label]:.1f} `{name}`")
                if others[label]:
                    other = ", ".join(f"{comm} {spent / 1e6:.1f} M cycles" for comm, spent in others[label].most_common(4))
                    print(f"\nOther threads on the shard's cpu: {other}.")


if __name__ == "__main__":
    main()
