#!/usr/bin/env python3
"""M24's exit: every arm's capture read beside the node's own figures and both hosts' samples.

    python3 -I m24-exit-report.py <captures dir> [--slim arms.json]      # the run's own files
    python3 -I m24-exit-report.py --from arms.json                       # the slim record again

An arm's capture (`r<round>-<kind>-<way>.json`, written by `m24-exit run`) says where its windows
were cut and what its scan did. The node's figures (`figures/<label>.jsonl`, a line a second from
`m24-node`) and the hosts' samples (`r<round>-samples-<host>.log`, `m24-exit-sample.sh`) are cut to
the scan's own seconds: the node's scan steps and eviction passes, its cpu, the bytes its NIC sent
and both hosts' TCP counters. Every figure is printed as its median over the rounds and its range,
and a difference is a result only where two arms' ranges do not overlap. `--slim` keeps each arm's
derived figures, so the tables can be printed again without the samples.
"""
import glob
import json
import os
import re
import statistics
import sys

# the TCP counters read beside a scan, as `nstat` names them
TCP = ["TcpRetransSegs", "TcpOutSegs", "TcpExtTCPLossProbes", "TcpExtTCPTimeouts", "TcpExtTCPFastRetrans",
       "TcpExtTCPSlowStartRetrans", "TcpExtTCPLostRetransmit",
       # O178: a probe of an answer that was not lost comes back as a duplicate, DSACKed by the client
       # (`DSACKOldSent` at the client, `DSACKRecv` at the node), and an acknowledgement sent at once is a
       # segment more into the node
       "TcpInSegs", "TcpExtTCPDSACKRecv", "TcpExtTCPDSACKOldSent"]
# the kinds of arm, in the order the tables print them, and what each is
KINDS = [
    ("arc-cell", "the cell alone, archived (the control)"),
    ("arc-rows", "archived, rows"),
    ("arc-partitions", "archived, partitions"),
    ("arc-filtered", "archived, filtered"),
    ("arc-projected", "archived, projected"),
    ("res-ctl", "the cell alone, resident (the control)"),
    ("res-rows", "resident, rows"),
    ("res-partitions", "resident, partitions"),
    ("res-other", "another client's cell beside a resident scan"),
    ("res-bulk", "the cell alone beside a paced bulk flow at the scan's rate (the twin)"),
]
# the arms judged against the twin as well as the control (item 391): a resident scan's cost to the
# reads is the scan's own only where its range is disjoint from a bulk flow's of its rate
TWINNED = ["res-rows", "res-partitions", "res-other"]
ALONE = [
    ("alone-rows", "rows"),
    ("alone-partitions", "partitions"),
    ("alone-filtered", "filtered"),
    ("alone-projected", "projected"),
    ("alone-rows1", "rows, one stream a shard"),
    ("res-alone", "resident, rows"),
    ("res-otherscan", "resident, rows, beside another client's cell"),
]
# an arm's name: its round, its group and its way
ARM = r"r(\d+)-(res|arc|alone|pace)-(\w+)$"


def control_of(kind):
    """The kind of arm a cell arm is read against: its own group's control where there is one."""
    if kind.startswith("pace-"):
        return "pace-ctl"
    if kind.startswith("res-"):
        return "res-ctl"
    return "arc-cell"


def samples(path):
    """One host's samples: a list of (unix seconds, nic, tcp, node cpu ticks by thread, disk)."""
    out, at, section, cur = [], None, None, None
    if not os.path.exists(path):
        return out
    with open(path, errors="replace") as lines:
        for line in lines:
            if line.startswith("@ "):
                if cur is not None:
                    out.append(cur)
                at = float(line[2:])
                cur = {"at": at, "nic": None, "tcp": {}, "threads": {}, "disk": None, "cpu": {}, "sched": {},
                       "rto": [], "ato": [], "rss_kb": None}
                section = None
            elif line.startswith("# "):
                section = line[2:].split()[0]
            elif cur is None:
                continue
            elif section == "nic":
                cur["nic"] = [int(x) for x in line.split()]
            elif section == "nstat":
                parts = line.split()
                if len(parts) >= 2 and parts[0] in TCP:
                    cur["tcp"][parts[0]] = int(parts[1])
            elif section == "threads":
                parts = line.split(None, 4)
                if len(parts) >= 4:
                    name = parts[4].strip() if len(parts) > 4 else ""
                    cur["threads"][parts[0]] = (int(parts[2]) + int(parts[3]), name)
            elif section == "disk":
                parts = line.split()
                # reads, sectors read, writes, sectors written, flushes of the whole device
                if cur["disk"] is None and len(parts) >= 17:
                    cur["disk"] = [int(parts[3]), int(parts[5]), int(parts[7]), int(parts[9]), int(parts[14])]
            elif section == "sched":
                parts = line.split()
                # a thread's ns on its cpu and ns waiting to run (item 391)
                if len(parts) >= 3:
                    cur["sched"][parts[0]] = (int(parts[1]), int(parts[2]))
            elif section == "rss":
                # the node's resident set in KiB (O202)
                parts = line.split()
                if parts and parts[0].isdigit():
                    cur["rss_kb"] = int(parts[0])
            elif section == "ss":
                # each connection's retransmission timeout and delayed-acknowledgement timeout, in ms,
                # from its info line (O178): the node's ends say the floor took, the client's its acks
                for token in line.split():
                    for key in ("rto", "ato"):
                        if token.startswith(key + ":"):
                            try:
                                cur[key].append(float(token[len(key) + 1:]))
                            except ValueError:
                                pass
            elif section == "stat":
                parts = line.split()
                # busy ticks: everything but idle and iowait
                ticks = [int(x) for x in parts[1:9]]
                cur["cpu"][parts[0]] = sum(ticks) - ticks[3] - ticks[4]
    if cur is not None:
        out.append(cur)
    return out


def nearest(series, at):
    """The sample nearest a time, or none when the series is empty or far from it."""
    if not series:
        return None
    best = min(series, key=lambda s: abs(s["at"] - at))
    return best if abs(best["at"] - at) <= 3 else None


def host_window(series, start, end):
    """What a host did between two times: its NIC's bytes, its TCP counters, the node's cpu."""
    a, b = nearest(series, start), nearest(series, end)
    if a is None or b is None or b["at"] <= a["at"]:
        return None
    secs = b["at"] - a["at"]
    out = {"secs": secs}
    if a["nic"] and b["nic"]:
        out["rx_bytes"] = b["nic"][0] - a["nic"][0]
        out["tx_bytes"] = b["nic"][1] - a["nic"][1]
    out["tcp"] = {name: b["tcp"].get(name, 0) - a["tcp"].get(name, 0) for name in TCP}
    # the connections' retransmission and delayed-acknowledgement timeouts, as `ss` read them every
    # fifth second inside the window (O178), their median over every connection and reading
    for key in ("rto", "ato"):
        values = [value for s in series if a["at"] <= s["at"] <= b["at"] for value in s.get(key, [])]
        out[key + "_ms"] = statistics.median(values) if values else None
    # the node's threads there at both ends, in clock ticks of a hundredth of a second
    ticks, by_name = 0, {}
    for tid, (end_ticks, name) in b["threads"].items():
        if tid in a["threads"]:
            took = end_ticks - a["threads"][tid][0]
            ticks += took
            # a thread's kind is its name less its number
            kind = re.sub(r"[-_ ]?\d+$", "", name) or name
            by_name[kind] = by_name.get(kind, 0) + took
    out["node_cpu_secs"] = ticks / 100.0
    out["node_cpu_by"] = {kind: took / 100.0 for kind, took in by_name.items() if took}
    # how long the node's threads waited to run, the shards' apart: a thread kept off its cpu by
    # another (item 391), in milliseconds a second; none from a sampler that read no schedstat
    if a.get("sched") and b.get("sched"):
        waited, shards = 0, 0
        for tid, (_, end_wait) in b["sched"].items():
            if tid in a["sched"]:
                took = end_wait - a["sched"][tid][1]
                waited += took
                if b["threads"].get(tid, (0, ""))[1].startswith("unnamed"):
                    shards += took
        out["run_delay_ms_per_s"] = waited / 1e6 / secs
        out["shard_run_delay_ms_per_s"] = shards / 1e6 / secs
    if a["disk"] and b["disk"]:
        out["disk"] = [y - x for x, y in zip(a["disk"], b["disk"])]
    # the node's resident set inside the window, its median and its peak in MiB (O202); none from a sampler
    # that read none
    rss = [s["rss_kb"] for s in series if a["at"] <= s["at"] <= b["at"] and s.get("rss_kb")]
    out["rss_mib"] = statistics.median(rss) / 1024.0 if rss else None
    out["rss_peak_mib"] = max(rss) / 1024.0 if rss else None
    return out


# QUERY_OPS' order on the node: a get is the first kind and an insert the third
GET, INSERT = 0, 2


def bucket_bounds(bucket):
    """A node's latency bucket's bounds in microseconds, as `shoal-core`'s `meter::bucket_bounds`."""
    if bucket < 4:
        return float(bucket), float(bucket + 1)
    octave, quarter = bucket // 4 + 1, bucket % 4
    width, low = 1 << (octave - 2), (4 + quarter) << (octave - 2)
    return float(low), float(low + width)


def bucket_percentile(buckets, quantile):
    """A quantile of the waits bucket counts hold, placed into its bucket, as the node's own is."""
    total = sum(buckets)
    if total < 1:
        return None
    target, below = quantile * total, 0.0
    for bucket, count in enumerate(buckets):
        if count > 0 and below + count >= target:
            low, high = bucket_bounds(bucket)
            return low + min(max((target - below) / count, 0.0), 1.0) * (high - low)
        below += count
    return None


def node_waits(rows, start_ms, end_ms):
    """The p99 of a get's and an insert's wait on the node between two times, from the figures'
    query counters (item 391): the buckets each kind gained, every shard's summed."""
    rows = [row for row in rows if "queries" in row]
    if not rows:
        return None
    a = min(rows, key=lambda r: abs(r["unix_ms"] - start_ms))
    b = min(rows, key=lambda r: abs(r["unix_ms"] - end_ms))
    if b["unix_ms"] <= a["unix_ms"] or abs(a["unix_ms"] - start_ms) > 3000 or abs(b["unix_ms"] - end_ms) > 3000:
        return None

    def summed(row, kind):
        out = []
        for shard in row["queries"]:
            for bucket, count in enumerate((shard.get("latency") or [[]] * 7)[kind]):
                out.extend([0] * (bucket + 1 - len(out)))
                out[bucket] += count
        return out

    waits = {}
    for name, kind in (("get", GET), ("insert", INSERT)):
        first, last = summed(a, kind), summed(b, kind)
        first.extend([0] * (len(last) - len(first)))
        gained = [later - earlier for earlier, later in zip(first, last)]
        waits[name + "_p99_us"] = bucket_percentile(gained, 0.99)
        waits[name + "_p50_us"] = bucket_percentile(gained, 0.50)
        waits[name + "_count"] = sum(gained)
    return waits


def figures(path):
    """The node's own figures, a line a second."""
    out = []
    if not os.path.exists(path):
        return out
    with open(path) as lines:
        for line in lines:
            try:
                row = json.loads(line)
            except ValueError:
                continue
            if "walks" in row:
                out.append(row)
    return out


def node_totals(row):
    """One line of figures summed over the node's shards."""
    total = {"steps": 0, "past_wall": 0, "past_1ms": 0, "past_10ms": 0, "past_cpu": 0, "longest_us": 0,
             "bytes": 0, "partitions": 0, "archived": 0, "resident": 0, "reads": 0, "answered": 0, "shed": 0,
             "client_rows": 0, "client_bytes": 0, "resident_passes": 0, "budget_passes": 0, "floor_passes": 0,
             "floor_checks": 0, "read_waits": 0, "take_waits": 0, "idle_bytes": 0, "trickled_bytes": 0,
             "abandoned": 0, "step_cpu_ns": 0, "budget_shed": 0}
    for shard in row["walks"]:
        if "scan" not in shard:
            continue
        scan, client = shard["scan"], shard.get("client", {})
        total["steps"] += scan["steps"]
        total["past_wall"] += scan["steps_past"][0]
        total["past_1ms"] += scan["steps_past"][1]
        total["past_10ms"] += scan["steps_past"][2]
        total["past_cpu"] += scan["captures"]["past_cpu"][0] + scan["encodes"]["past_cpu"][0]
        total["step_cpu_ns"] += scan["captures"]["all"]["cpu_ns"] + scan["encodes"]["all"]["cpu_ns"]
        total["longest_us"] = max(total["longest_us"], scan["longest_step_us"])
        for key in ("bytes", "partitions", "archived", "resident", "reads", "abandoned"):
            total[key] += scan[key]
        total["answered"] += client.get("answered", 0)
        total["shed"] += client.get("shed", 0)
        total["client_rows"] += client.get("rows", 0)
        total["client_bytes"] += client.get("bytes", 0)
        for key in ("read_waits", "take_waits", "idle_bytes", "trickled_bytes", "budget_shed"):
            total[key] += shard.get(key, 0)
    for shard in row.get("evictions", []):
        for key in ("resident_passes", "budget_passes", "floor_passes", "floor_checks"):
            total[key] += shard.get(key, 0)
    return total


def node_window(rows, start_ms, end_ms):
    """What the node's figures gained between two times."""
    if not rows:
        return None
    a = min(rows, key=lambda r: abs(r["unix_ms"] - start_ms))
    b = min(rows, key=lambda r: abs(r["unix_ms"] - end_ms))
    if b["unix_ms"] <= a["unix_ms"] or abs(a["unix_ms"] - start_ms) > 3000 or abs(b["unix_ms"] - end_ms) > 3000:
        return None
    first, last = node_totals(a), node_totals(b)
    out = {key: last[key] - first[key] for key in last if key != "longest_us"}
    # the longest step is the node's since its start, so it is the window's only if it grew in it
    out["longest_us"] = last["longest_us"]
    out["longest_grew"] = last["longest_us"] > first["longest_us"]
    out["secs"] = (b["unix_ms"] - a["unix_ms"]) / 1000.0
    return out


def encode_totals(row):
    """One line of figures' encode steps of the scan class, summed over the node's shards, each shard's
    steps past 100 µs on their own cpu apart (O180)."""
    total = {"steps": 0, "rows": 0, "cpu_ns": 0, "past_wall": 0, "past_cpu": 0, "past_cpu_faulted": 0,
             "past_switched": 0, "long_steps": 0, "long_rows": 0, "long_cpu_ns": 0, "shards_past_cpu": [],
             "shards_steps": []}
    for shard in row["walks"]:
        encodes = shard.get("scan", {}).get("encodes")
        if not encodes:
            continue
        total["steps"] += encodes["all"]["steps"]
        total["rows"] += encodes["all"]["rows"]
        total["cpu_ns"] += encodes["all"]["cpu_ns"]
        total["past_wall"] += (encodes["past"] or [0])[0]
        total["past_cpu"] += (encodes["past_cpu"] or [0])[0]
        total["past_cpu_faulted"] += encodes["past_cpu_faulted"]
        total["past_switched"] += encodes["past_switched"]
        total["long_steps"] += encodes["long"]["steps"]
        total["long_rows"] += encodes["long"]["rows"]
        total["long_cpu_ns"] += encodes["long"]["cpu_ns"]
        total["shards_past_cpu"].append((encodes["past_cpu"] or [0])[0])
        total["shards_steps"].append(encodes["all"]["steps"])
    return total


def encode_window(rows, start_ms, end_ms):
    """What the node's scan encode steps did between two times (O180)."""
    if not rows:
        return None
    a = min(rows, key=lambda r: abs(r["unix_ms"] - start_ms))
    b = min(rows, key=lambda r: abs(r["unix_ms"] - end_ms))
    if b["unix_ms"] <= a["unix_ms"] or abs(a["unix_ms"] - start_ms) > 3000 or abs(b["unix_ms"] - end_ms) > 3000:
        return None
    first, last = encode_totals(a), encode_totals(b)
    out = {key: last[key] - first[key] for key in last if not key.startswith("shards_")}
    # each shard's steps past 100 µs on its own cpu a 10,000 of its own steps, in shard order
    out["shards_per_10k"] = [ratio((p1 - p0) * 10000.0, s1 - s0) for p0, p1, s0, s1 in
                             zip(first["shards_past_cpu"], last["shards_past_cpu"], first["shards_steps"], last["shards_steps"])]
    out["secs"] = (b["unix_ms"] - a["unix_ms"]) / 1000.0
    return out


def alloc_spans(path, start_ms, end_ms):
    """What the allocator did to the node's shards between two times, from the trace of its host
    (`o180-alloc.bt`, O180): none where the file is not there.

    Its seconds carry the wall's second beside the monotonic clock, as `item-391-fsync.bt`'s do, so
    its calls are placed on the wall to within half a second; the window is cut a second inside each
    end for it."""
    if not os.path.exists(path):
        return None
    calls, seconds, offsets = [], [], []
    names = ["D", "F", "O", "U", "P"]
    with open(path) as lines:
        for line in lines:
            parts = line.split()
            if len(parts) == 7 and parts[0] == "c":
                calls.append((int(parts[1]), int(parts[2]), parts[4], int(parts[5])))
            # `<wall s> <at> D <4> F <4> O <4> U <4> P <4> T <taken> <sent> Q <faults>`
            elif len(parts) == 32 and parts[2] == "D" and parts[27] == "T" and parts[30] == "Q":
                wall_ms = int(parts[0]) * 1000 + 500
                offsets.append(wall_ms - int(parts[1]))
                figures = {}
                # each call's four figures follow its letter
                for index, name in enumerate(names):
                    at = 2 + index * 5
                    figures[name] = [int(value) for value in parts[at + 1:at + 5]]
                figures["T"] = [int(parts[28]), int(parts[29])]
                figures["Q"] = [int(parts[31])]
                seconds.append((wall_ms, figures))
    if not offsets:
        return None
    offset = statistics.median(offsets)
    first, last = start_ms + 1000, end_ms - 1000
    inside = [figures for wall_ms, figures in seconds if first <= wall_ms < last]
    secs = max(len(inside), 1)
    out = {"secs": len(inside)}
    for name, key in zip(names, ("dontneed", "free", "other", "munmap", "mmap")):
        count = sum(f[name][0] for f in inside)
        out[f"{key}_per_sec"] = count / secs
        out[f"{key}_mean_us"] = ratio(sum(f[name][1] for f in inside), count)
        out[f"{key}_max_us"] = max((f[name][2] for f in inside), default=0)
        out[f"{key}_over_100"] = sum(f[name][3] for f in inside)
    out["shootdowns_taken_per_sec"] = sum(f["T"][0] for f in inside) / secs
    out["shootdowns_sent_per_sec"] = sum(f["T"][1] for f in inside) / secs
    out["faults_per_sec"] = sum(f["Q"][0] for f in inside) / secs
    # every call past 100 µs inside the window, and the longest
    long_calls = [(us, call, behaviour) for at, us, call, behaviour in calls
                  if first <= at + offset < last and us > 100]
    out["calls_over_100"] = len(long_calls)
    out["longest_call_us"] = max((us for us, _, _ in long_calls), default=0)
    return out


def steps_spans(path, start_ms, end_ms):
    """What the kernel did inside each of the shards' long steps between two times, from the trace of the
    node's host (`o180-steps.bt`, O180): none where the file is not there.

    A long step is one past 100 µs by the wall as the trace timed it, between its clock's two reads of
    its thread's cpu. Its wall is split into its time off its cpu, its cpu's interrupts and softirqs, its
    page faults and its system calls, and what is left, its work in user space. Its seconds carry the
    wall's second beside the monotonic clock, so the window is cut a second inside each end."""
    if not os.path.exists(path):
        return None
    longs, seconds, offsets, senders = [], [], [], []
    with open(path) as lines:
        for line in lines:
            parts = line.split()
            # `L <at> <wall> <cpu> <off> <hard> <ipis> <soft> <vec> <vec µs> <faults> <fault µs> <sys µs> <sys> <gap>`
            if len(parts) == 15 and parts[0] == "L":
                longs.append([int(value) for value in parts[1:]])
            # `<wall s> <at> S <4> G <6>`
            elif len(parts) == 14 and parts[2] == "S" and parts[7] == "G":
                wall_ms = int(parts[0]) * 1000 + 500
                offsets.append(wall_ms - int(parts[1]))
                seconds.append((wall_ms, [int(value) for value in parts[3:7] + parts[8:14]]))
            # `@senders[<comm>, <the node's>]: <count>`, the run's whole
            else:
                match = re.match(r"@senders\[(.*), (true|false|1|0)\]: (\d+)$", line.strip())
                if match:
                    senders.append((match.group(1), match.group(2) in ("1", "true"), int(match.group(3))))
    if not offsets:
        return None
    offset = statistics.median(offsets)
    first, last = start_ms + 1000, end_ms - 1000
    inside = [figures for wall_ms, figures in seconds if first <= wall_ms < last]
    steps = [s for s in longs if first <= s[0] + offset < last]
    out = {"secs": len(inside), "long": len(steps)}
    totals = [sum(f[index] for f in inside) for index in range(10)]
    out["steps"], out["steps_long"], out["polls"], out["polls_long"] = totals[:4]
    # a step's long share by the time its thread spent since its last interval
    out["by_gap"] = [(totals[4], totals[5]), (totals[6], totals[7]), (totals[8], totals[9])]
    # each long step's wall split by what took it, and what took the most of it
    held = {"off cpu": 0, "interrupts": 0, "softirqs": 0, "faults": 0, "system calls": 0, "its work": 0}
    vectors, calls, parts_us = {}, {}, {key: [] for key in held}
    for _, wall, _, off, hard, _, soft, vec, vec_us, _, fault_us, sys_us, sys_id, _ in steps:
        work = max(wall - off - hard - soft - fault_us - sys_us, 0)
        split = {"off cpu": off, "interrupts": hard, "softirqs": soft, "faults": fault_us, "system calls": sys_us,
                 "its work": work}
        held[max(split, key=split.get)] += 1
        for key, value in split.items():
            parts_us[key].append(value)
        if soft:
            vectors[vec] = vectors.get(vec, 0) + 1
        if sys_us:
            calls[sys_id] = calls.get(sys_id, 0) + 1
    out["held_by"] = held
    out["median_us"] = {key: statistics.median(values) if values else None for key, values in parts_us.items()}
    out["wall_median_us"] = statistics.median([s[1] for s in steps]) if steps else None
    out["ipis"] = sum(s[5] for s in steps)
    out["vectors"], out["calls"] = vectors, calls
    out["senders"] = sorted(senders, key=lambda s: -s[2])[:6]
    return out


def perf_spans(path, start_ms, end_ms):
    """The shards' cpus' counters a second between two times, summed over the cpus, from `perf stat`'s
    intervals on the node's host (O180): none where the file is not there. An interval is placed on the
    wall by the time `perf` started at, the file's first line, and the window is cut a second inside each
    end."""
    if not os.path.exists(path):
        return None
    started, per_second = None, {}
    with open(path) as lines:
        for line in lines:
            if line.startswith("wall "):
                started = float(line.split()[1]) * 1000.0
                continue
            parts = line.strip().split(",")
            # `<interval s>,CPU<n>,<count>,<unit>,<event>,<run time>,<percent running>,...`
            if len(parts) < 5 or not parts[1].startswith("CPU"):
                continue
            try:
                at, count = float(parts[0]), float(parts[2])
            except ValueError:
                continue
            key = round(at)
            per_second.setdefault(key, {})
            per_second[key][parts[4]] = per_second[key].get(parts[4], 0.0) + count
    if started is None or not per_second:
        return None
    first, last = start_ms + 1000, end_ms - 1000
    inside = [counts for at, counts in per_second.items() if first <= started + at * 1000.0 < last]
    if not inside:
        return None
    events = {name for counts in inside for name in counts}
    out = {"secs": len(inside)}
    for name in events:
        out[name] = sum(counts.get(name, 0.0) for counts in inside) / len(inside)
    return out


def ratio(top, bottom):
    """One figure over another, or none when there is nothing to divide by."""
    return top / bottom if bottom else None


def derive(caps, name, capture, host_series, cache):
    """Everything the tables read of one arm."""
    match = re.match(ARM, name)
    rnd, group, way = int(match.group(1)), match.group(2), match.group(3)
    arm = {"round": rnd, "kind": f"{group}-{way}", "label": name}
    before, during, after = capture["before"], capture["during"], capture["after"]
    arm["ops"] = [w["ops_per_sec"] for w in (before, during, after)]
    arm["failed"] = sum(w["failed"] for w in (before, during, after))
    for kind in ("read", "insert"):
        arm[f"{kind}_p99"] = [w[kind]["p99_us"] for w in (before, during, after)]
        arm[f"{kind}_p50"] = [w[kind]["p50_us"] for w in (before, during, after)]
        arm[f"{kind}_p99_sec"] = [w[f"{kind}_p99_second_median_us"] for w in (before, during, after)]
        arm[f"{kind}_ratio"] = ratio(during[kind]["p99_us"], before[kind]["p99_us"])
        arm[f"{kind}_ratio_sec"] = ratio(during[f"{kind}_p99_second_median_us"], before[f"{kind}_p99_second_median_us"])
    arm["ops_ratio"] = ratio(during["ops_per_sec"], before["ops_per_sec"])
    arm["during_secs"] = capture["marks"]["after"] - capture["marks"]["scan"]
    arm["driver_cpu_ms"] = capture["cpu_ms"]
    # the scan's seconds on the wall, which the samples and the node's figures are cut at
    start_ms = capture["started_unix_ms"] + capture["marks"]["scan"] * 1000
    scan = capture.get("scan")
    end_ms = start_ms + (scan["millis"] if scan else arm["during_secs"] * 1000)
    if scan:
        secs = scan["millis"] / 1000.0
        arm["scan"] = {
            "whole": scan["finished"] and scan["rows"] == scan["rows_expected"] and scan["id_sum"] == scan["id_sum_expected"],
            "error": scan["error"], "secs": secs, "rows": scan["rows"], "rows_read": scan["rows_read"],
            "pages": scan["pages"], "bytes": scan["bytes"], "asked_again": scan["asked_again"], "cut": scan["cut"],
            "streams": scan["streams"], "longest_frame": scan["longest_frame"], "first_page_ms": scan["first_page_ms"],
            "rows_per_sec": ratio(scan["rows"], secs), "read_per_sec": ratio(scan["rows_read"], secs),
            "mib_per_sec": ratio(scan["bytes"] / 1048576.0, secs),
            "bytes_per_row": ratio(scan["bytes"], scan["rows"]),
            "driver_cpu_us_per_row": ratio(scan["cpu_ms"] * 1000.0, scan["rows"]),
            "driver_cpu_us_per_read": ratio(scan["cpu_ms"] * 1000.0, scan["rows_read"]),
        }
    # the node's own figures: the resident arms share the file the round's fresh node wrote
    label = f"r{rnd}-fresh" if group == "res" else name
    if label not in cache:
        cache[label] = figures(os.path.join(caps, "figures", f"{label}.jsonl"))
    arm["node"] = node_window(cache[label], start_ms, end_ms)
    # and how long its gets and inserts waited on the node itself, beside the window before (item 391)
    lead_ms = capture["started_unix_ms"] + capture["marks"]["before"] * 1000
    arm["node_waits"] = node_waits(cache[label], start_ms, end_ms)
    arm["node_waits_before"] = node_waits(cache[label], lead_ms, start_ms) if start_ms > lead_ms else None
    # and each write's stages on the node, in a build that profiles them (item 391)
    stages_path = os.path.join(caps, "figures", f"{label}.stages")
    before_spans = stage_spans(stages_path, lead_ms, start_ms)
    during_spans = stage_spans(stages_path, start_ms, end_ms)
    if before_spans is not None and during_spans is not None:
        p99 = lambda values: sorted(values)[int(len(values) * 0.99)] if values else None
        arm["stages"] = {
            "before": {name: p99(values) for name, values in before_spans.items()},
            "during": {name: p99(values) for name, values in during_spans.items()},
            "before_count": len(before_spans["on the node"]),
            "during_count": len(during_spans["on the node"]),
        }
    # and its fsyncs on the node's host, in an arm traced there (item 391)
    trace_path = os.path.join(caps, f"{name}.trace")
    before_trace = trace_spans(trace_path, lead_ms, start_ms)
    during_trace = trace_spans(trace_path, start_ms, end_ms)
    if before_trace is not None and during_trace is not None:
        p99 = lambda values: sorted(values)[int(len(values) * 0.99)] if values else None
        def summed(spans, first_ms, last_ms):
            secs = max((last_ms - first_ms - 2000) / 1000.0, 1.0)
            summary = {key: value for key, value in spans.items() if not isinstance(value, (list, dict))}
            summary["held_by"] = spans["held_by"]
            summary["kernel_p99"] = p99(spans["kernel"])
            summary["ring_p99"] = p99(spans["ring"])
            summary["rate"] = len(spans["ring"]) / secs
            return summary
        arm["trace"] = {"before": summed(before_trace, lead_ms, start_ms), "during": summed(during_trace, start_ms, end_ms)}
    # the scan's encode steps alone (O180), and what the allocator did to the shards and their cpus'
    # counters, before the scan and beside it, in an arm traced or counted on the node's host
    if scan:
        arm["encodes"] = encode_window(cache[label], start_ms, end_ms)
    for key, reader, ext in (("alloc", alloc_spans, "alloc"), ("perf", perf_spans, "perf"),
                             ("steps", steps_spans, "steps")):
        path = os.path.join(caps, f"{name}.{ext}")
        before_spans, during_spans = reader(path, lead_ms, start_ms), reader(path, start_ms, end_ms)
        if during_spans is not None:
            arm[key] = {"before": before_spans, "during": during_spans}
    for host in ("titan", "europa"):
        arm[host] = host_window(host_series.get((rnd, host), []), start_ms / 1000.0, end_ms / 1000.0)
        # and the window before, for a rate to read the scan's against
        lead_ms = capture["started_unix_ms"] + capture["marks"]["before"] * 1000
        if not capture["alone"] and start_ms > lead_ms:
            arm[host + "_before"] = host_window(host_series.get((rnd, host), []), lead_ms / 1000.0, start_ms / 1000.0)
    if scan and arm["titan"]:
        read = scan["rows_read"]
        arm["scan"]["node_cpu_us_per_read"] = ratio(arm["titan"]["node_cpu_secs"] * 1e6, read)
        arm["scan"]["wire_bytes_per_row"] = ratio(arm["titan"].get("tx_bytes", 0), scan["rows"])
        arm["scan"]["wire_mib_per_sec"] = ratio(arm["titan"].get("tx_bytes", 0) / 1048576.0, arm["titan"]["secs"])
    if scan and arm["node"]:
        arm["scan"]["node_partitions_per_sec"] = ratio(arm["node"]["partitions"], arm["node"]["secs"])
        arm["scan"]["node_mib_per_sec"] = ratio(arm["node"]["bytes"] / 1048576.0, arm["node"]["secs"])
        arm["scan"]["step_cpu_us_per_read"] = ratio(arm["node"]["step_cpu_ns"] / 1000.0, scan["rows_read"])
    return arm


def gather(caps):
    """Every arm of a run, derived."""
    host_series, cache, arms = {}, {}, []
    for path in sorted(glob.glob(os.path.join(caps, "r*-samples-*.log"))):
        match = re.match(r"r(\d+)-samples-(\w+)\.log$", os.path.basename(path))
        host_series[(int(match.group(1)), match.group(2))] = samples(path)
    for path in sorted(glob.glob(os.path.join(caps, "r*-*.json"))):
        name = os.path.basename(path)[:-5]
        if not re.match(ARM, name):
            continue
        with open(path) as file:
            arms.append(derive(caps, name, json.load(file), host_series, cache))
    loads = []
    for path in sorted(glob.glob(os.path.join(caps, "r*-load.json"))):
        with open(path) as file:
            # a load still being written, as a run read while it goes has, holds nothing yet
            lines = file.read().strip().splitlines()
            if lines:
                loads.append(json.loads(lines[-1]))
    # a sweep's shares, by their tags, as its run says them
    shares = {}
    run = os.path.join(caps, "run.txt")
    if os.path.exists(run):
        with open(run) as file:
            for line in file:
                if line.startswith("mode the pace sweep, shares "):
                    for item in line.split("shares ", 1)[1].split(", other client")[0].split():
                        tag, _, value = item.partition("=")
                        shares[tag] = value
    return {"arms": arms, "loads": loads, "shares": shares}


def share_order(tag, shares):
    """Where a sweep's share sorts: no pace first, then by its percent."""
    # the share alone, before any option an item moves its arm by
    value = shares.get(tag, tag).split(",")[0]
    if value in ("null", "none"):
        return -1.0
    try:
        return float(value.rstrip("%"))
    except ValueError:
        return 1e9


def pace_group(tag):
    """Where a sweep's arm sorts among the kinds: the scanner's cell by share, then a projected or
    filtered scan's, then another client's cell."""
    if tag.startswith("other"):
        return 2
    return 1 if tag in ("projected", "filtered") else 0


def pace_report(data):
    """The share's sweep: each share's cell and scan beside the round's control."""
    arms, shares = data["arms"], data.get("shares", {})
    # every share's arm, another client's cell after the scanner's own; the scan beside another
    # client's cell is read with it, never as a row of its own
    tags = sorted({arm["kind"][5:] for arm in arms if arm["kind"].startswith("pace-") and arm["kind"] != "pace-ctl"
                   and not arm["kind"].endswith("scan")},
                  key=lambda tag: (pace_group(tag), share_order(tag, shares), tag))
    if not tags:
        return
    control = pick(arms, "pace-ctl")
    print("## The share's sweep\n")
    print("Each share's node was made fresh and loaded, and the cell ran beside a scan of its resident rows in rows; "
          "the control is the cell alone on a node made fresh and loaded. W7's budget is "
          "`max(1.10 x before, before + 0.1 ms)`, judged at the medians, and a ratio is the scan's only where its "
          "range is disjoint from the control's.\n")
    print("| Share | Scan, s | MiB/s of bodies | titan sent MiB/s | Read p99 before, µs | During, µs | Read ratio | "
          "vs control | Insert p99 before, µs | During, µs | Insert ratio | vs control | Budget | "
          "titan resent /s | Steps past 100 µs, a 10,000 | Shards waiting to run, ms/s |")
    print("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |")
    for tag in ["ctl"] + tags:
        rows = pick(arms, "pace-" + tag)
        if not rows:
            continue
        verdicts = []
        for op in ("read", "insert"):
            before = statistics.median([arm[f"{op}_p99"][0] for arm in rows])
            during = statistics.median([arm[f"{op}_p99"][1] for arm in rows])
            verdicts.append(f"{op} {'within' if budget(before, during) else 'OVER'}")
        # another client's cell ran no scan: its scan is the arm beside it
        beside = rows if not tag.startswith("other") else pick(arms, f"pace-{tag}scan")
        scans = [arm["scan"] for arm in beside if "scan" in arm]
        vs = lambda key: "-" if tag == "ctl" else disjoint(span([a[key] for a in rows]), span([a[key] for a in control]))
        sent = [ratio(get(a, "titan", "tx_bytes") / 1048576.0, get(a, "titan", "secs"))
                if get(a, "titan", "tx_bytes") is not None else None for a in rows]
        resent = [ratio(get(a, "titan", "tcp", "TcpRetransSegs"), get(a, "titan", "secs"))
                  if get(a, "titan", "tcp", "TcpRetransSegs") is not None else None for a in rows]
        steps = [ratio(get(a, "node", "past_wall") * 10000.0, get(a, "node", "steps"))
                 if get(a, "node", "steps") else None for a in rows]
        label = "the control" if tag == "ctl" else f"{tag}: {shares.get(tag, tag)}"
        if tag.startswith("other"):
            label = f"{label}, another client's cell"
        elif tag in ("projected", "filtered"):
            label = f"{label}, {tag}"
        print(f"| {label} | {spread([x['secs'] for x in scans], 1)} | {spread([x['mib_per_sec'] for x in scans], 1)} | "
              f"{spread(sent, 1)} | {spread([a['read_p99'][0] for a in rows], 0)} | "
              f"{spread([a['read_p99'][1] for a in rows], 0)} | {spread([a['read_ratio'] for a in rows])} | "
              f"{vs('read_ratio')} | {spread([a['insert_p99'][0] for a in rows], 0)} | "
              f"{spread([a['insert_p99'][1] for a in rows], 0)} | {spread([a['insert_ratio'] for a in rows])} | "
              f"{vs('insert_ratio')} | {', '.join(verdicts)} | {spread(resent, 1)} | {spread(steps, 1)} | "
              f"{spread([get(a, 'titan', 'shard_run_delay_ms_per_s') for a in rows], 2)} |")
    print()
    waits = [arm for arm in arms if arm["kind"].startswith("pace-") and arm.get("node_waits")]
    if not waits:
        return
    print("### On the node\n")
    print("How long the cell's gets and inserts waited on the node itself, from their frame's arrival to "
          "their answer's write, by the node's own query counters (item 391), beside the cell's own p99 at "
          "the client. A rise at the client the node's wait does not show was spent outside the node's "
          "threads: in its kernel, on the wire, or at the client.\n")
    print("| Share | Node's get p99 before, µs | During, µs | Client's read p99 before, µs | During, µs | "
          "Node's insert p99 before, µs | During, µs |")
    print("| --- | --- | --- | --- | --- | --- | --- |")
    for tag in ["ctl"] + tags:
        rows = [arm for arm in pick(arms, "pace-" + tag) if arm.get("node_waits")]
        if not rows:
            continue
        label = "the control" if tag == "ctl" else f"{tag}: {shares.get(tag, tag)}"
        print(f"| {label} | {spread([get(a, 'node_waits_before', 'get_p99_us') for a in rows], 0)} | "
              f"{spread([get(a, 'node_waits', 'get_p99_us') for a in rows], 0)} | "
              f"{spread([a['read_p99'][0] for a in rows], 0)} | {spread([a['read_p99'][1] for a in rows], 0)} | "
              f"{spread([get(a, 'node_waits_before', 'insert_p99_us') for a in rows], 0)} | "
              f"{spread([get(a, 'node_waits', 'insert_p99_us') for a in rows], 0)} |")
    print()


def rto_report(data):
    """O178: the cell alone at each minimum retransmission timeout a client's connection holds, and with
    its client acknowledging every answer at once, each beside the round's control."""
    arms, shares = data["arms"], data.get("shares", {})
    # the sweep's arms that move the minimum or the client's acknowledgements, in the run's order
    tags = [tag for tag, value in shares.items() if "rto=" in value or "quickack=" in value]
    if not tags:
        return
    control = pick(arms, "pace-ctl")

    # a host's counter over the arm's window, a second; none where the arm read no samples
    def rate(arm, host, name):
        took, secs = get(arm, host, "tcp", name), get(arm, host, "secs")
        return took / secs if took is not None and secs else None

    print("## The client's minimum retransmission timeout (O178)\n")
    print("Each arm is the cell alone on a node made fresh and loaded, read over its middle window; each figure is "
          "its median over the rounds and its range. The control holds a client's connection at the node's default "
          "minimum, 5 ms. A probe of an answer that was not lost comes back as a duplicate the client DSACKs. `rto` "
          "and `ato` are the median of every connection's as `ss` read them every fifth second: the node's ends' "
          "retransmission timeout, which says the floor took, and the client's ends' delayed-acknowledgement "
          "timeout. `vs control` is whether an arm's range is disjoint from the control's.\n")
    print("| Arm | titan rto, ms | europa ato, ms | titan loss probes /s | titan DSACKs in /s | europa DSACKs sent /s | "
          "titan resent /s | titan segments in /s | Ops /s | Read p99, µs | vs control | Insert p99, µs | "
          "vs control |")
    print("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |")
    for tag in ["ctl"] + tags:
        rows = pick(arms, "pace-" + tag)
        if not rows:
            continue
        vs = lambda op: "-" if tag == "ctl" else disjoint(span([a[f"{op}_p99"][1] for a in rows]),
                                                         span([a[f"{op}_p99"][1] for a in control]))
        label = "the control: 5 ms" if tag == "ctl" else f"{tag}: {shares.get(tag, tag).replace('cell,', '')}"
        print(f"| {label} | {spread([get(a, 'titan', 'rto_ms') for a in rows], 1)} | "
              f"{spread([get(a, 'europa', 'ato_ms') for a in rows], 1)} | "
              f"{spread([rate(a, 'titan', 'TcpExtTCPLossProbes') for a in rows])} | "
              f"{spread([rate(a, 'titan', 'TcpExtTCPDSACKRecv') for a in rows])} | "
              f"{spread([rate(a, 'europa', 'TcpExtTCPDSACKOldSent') for a in rows])} | "
              f"{spread([rate(a, 'titan', 'TcpRetransSegs') for a in rows])} | "
              f"{spread([rate(a, 'titan', 'TcpInSegs') for a in rows], 0)} | "
              f"{spread([a['ops'][1] for a in rows], 0)} | {spread([a['read_p99'][1] for a in rows], 0)} | "
              f"{vs('read')} | {spread([a['insert_p99'][1] for a in rows], 0)} | {vs('insert')} |")
    print()


def counter(spans, name):
    """A counter a second from an arm's `perf stat` spans, by its event's name as `perf` printed it, or
    none where it was not counted."""
    if not spans:
        return None
    if name in spans:
        return spans[name]
    # a raw event `perf` may print as its PMU's, `cpu/<name>/`
    for key, value in spans.items():
        if key != "secs" and key.strip("/").split("/")[-1] == name:
            return value
    return None


def o180_report(data):
    """O180: a scan's encode steps past 100 µs on their own cpu, what the allocator did to the shards
    beside them, and the shards' cpus' counters, each arm traced or counted on the node's host."""
    arms, shares = data["arms"], data.get("shares", {})
    # the sweep's arms traced or counted, in the run's order, the paced one at the default first among equals
    tags = [tag for tag, value in shares.items() if "alloctrace=" in value or "perf=" in value or "stepstrace=" in value]
    if not tags:
        return
    reference = "p25" if "p25" in tags else tags[0]
    label = lambda tag: (f"{tag}: " + shares.get(tag, tag).replace(",alloctrace=1", "").replace(",perf=1", "")
                         .replace(",stepstrace=1", ""))

    # an arm's figure a round, from its encode steps
    def per(rows, top, bottom, scale=1.0):
        return [ratio(get(a, "encodes", top) * scale, get(a, "encodes", bottom))
                if get(a, "encodes", top) is not None and get(a, "encodes", bottom) else None for a in rows]

    print("## A paced scan's long encode steps (O180)\n")
    print("Each arm is the cell beside a scan of its resident rows, on a node made fresh and loaded, read over the "
          "scan's own seconds from the node's own figures; each figure is its median over the rounds and its range. "
          "A step past 100 µs on its own cpu passed it by its work, by the interrupts its cpu took (titan has no irq "
          "time accounting), or by what the kernel did for it inside, a page fault or a system call. A long step is "
          f"one past 100 µs by the wall. `vs {reference}` is whether an arm's range is disjoint from {reference}'s.\n")
    print(f"| Arm | Scan, s | Encode steps | Rows a step | Past 100 µs by the wall, a 10,000 | On their own cpu, a 10,000 | "
          f"vs {reference} | Of them faulted, a 10,000 | Long steps switched off their cpu, a 10,000 | A long step's rows | "
          "Its own cpu a row, µs | Every step's own cpu a row, µs | Each shard's, on their own cpu, a 10,000 |")
    print("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |")
    own = {tag: per(pick(arms, "pace-" + tag), "past_cpu", "steps", 10000.0) for tag in tags}
    for tag in tags:
        rows = [a for a in pick(arms, "pace-" + tag) if a.get("encodes")]
        if not rows:
            continue
        vs = "-" if tag == reference else disjoint(span(own[tag]), span(own[reference]))
        shards = " / ".join(f"{statistics.median(v):.0f}" for v in zip(*[
            [x if x is not None else 0.0 for x in a["encodes"]["shards_per_10k"]] for a in rows]))
        print(f"| {label(tag)} | {spread([get(a, 'scan', 'secs') for a in rows], 1)} | "
              f"{spread([get(a, 'encodes', 'steps') for a in rows], 0)} | {spread(per(rows, 'rows', 'steps'), 1)} | "
              f"{spread(per(rows, 'past_wall', 'steps', 10000.0), 1)} | {spread(own[tag], 1)} | {vs} | "
              f"{spread(per(rows, 'past_cpu_faulted', 'steps', 10000.0), 1)} | "
              f"{spread(per(rows, 'past_switched', 'steps', 10000.0), 1)} | "
              f"{spread(per(rows, 'long_rows', 'long_steps'), 1)} | "
              f"{spread(per(rows, 'long_cpu_ns', 'long_rows', 0.001), 2)} | "
              f"{spread(per(rows, 'cpu_ns', 'rows', 0.001), 2)} | {shards} |")
    print()

    traced = [tag for tag in tags if any(a.get("alloc") for a in pick(arms, "pace-" + tag))]
    if traced:
        print("### What the allocator did to the shards\n")
        print("The node's own threads on the shards' cpus, by a trace of titan (`o180-alloc.bt`), in the window "
              "before the arm's scan and beside it, a second: `madvise(MADV_DONTNEED)` is mimalloc's purge of an "
              "empty page, which waits for every other cpu running the node to flush its TLB. A shootdown taken is "
              "a shards' cpu flushing its TLB for another cpu, of any process. Beside them, the scan's encode steps "
              "past 100 µs on their own cpu a second, from the node's figures.\n")
        print("| Arm | Encode steps past 100 µs on their own cpu a second | DONTNEED a second, before, during | "
              "Their mean, µs | Past 100 µs a second | Calls of every kind past 100 µs a second | Longest, µs | "
              "FREE a second | munmap a second | mmap a second | Shootdowns taken a second, before, during | "
              "Faults a second, before, during |")
        print("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |")
        for tag in traced:
            rows = [a for a in pick(arms, "pace-" + tag) if a.get("alloc")]
            during = lambda key, scale=1.0: spread([get(a, "alloc", "during", key) for a in rows], 1, scale)
            pair = lambda key: (f"{spread([get(a, 'alloc', 'before', key) for a in rows], 1)}, "
                                f"{spread([get(a, 'alloc', 'during', key) for a in rows], 1)}")
            over = lambda key: spread([ratio(get(a, "alloc", "during", key), get(a, "alloc", "during", "secs"))
                                       for a in rows], 2)
            print(f"| {label(tag)} | {spread(per(rows, 'past_cpu', 'secs'), 2)} | {pair('dontneed_per_sec')} | "
                  f"{during('dontneed_mean_us')} | {over('dontneed_over_100')} | {over('calls_over_100')} | "
                  f"{spread([get(a, 'alloc', 'during', 'longest_call_us') for a in rows], 0)} | "
                  f"{during('free_per_sec')} | {during('munmap_per_sec')} | {during('mmap_per_sec')} | "
                  f"{pair('shootdowns_taken_per_sec')} | {pair('faults_per_sec')} |")
        print()

    counted = [tag for tag in tags if any(a.get("perf") for a in pick(arms, "pace-" + tag))]
    if counted:
        print("### The shards' cpus\n")
        print("Every shard's cpu counted by `perf stat` on titan, summed over the cpus, a second: the cell's work "
              "on them as well as the scan's. A scan's own is its seconds' rise over the window before it on the "
              "same node, divided by the rows its encode steps took a second. Cold caches would raise its L2 and "
              "dTLB misses a row; the allocator's purge and faults, its kernel cycles a row.\n")
        print("| Arm | Cycles a second, G, before, during | IPC before, during | Kernel's share of cycles, before, during | "
              "Cycles an encoded row | Kernel cycles an encoded row | L2 misses an encoded row | "
              "dTLB misses an encoded row |")
        print("| --- | --- | --- | --- | --- | --- | --- | --- |")
        events = {"cycles": "cycles", "kernel": "cycles:k", "instructions": "instructions",
                  "l2": "l2_cache_req_stat.ic_dc_miss_in_l2", "dtlb": "ls_l1_d_tlb_miss.all"}
        for tag in counted:
            rows = [a for a in pick(arms, "pace-" + tag) if a.get("perf") and a["perf"].get("before")]

            # a counter a second in a window of an arm
            def at(arm, window, key):
                return counter(arm["perf"][window], events[key])

            # what the scan added a row it encoded: its seconds' rise over the window before, over its rows a second
            def a_row(arm, key):
                before, during = at(arm, "before", key), at(arm, "during", key)
                rows_per_sec = ratio(get(arm, "encodes", "rows"), get(arm, "encodes", "secs"))
                if before is None or during is None or not rows_per_sec:
                    return None
                return (during - before) / rows_per_sec

            both = lambda make, digits=2: (f"{spread([make(a, 'before') for a in rows], digits)}, "
                                           f"{spread([make(a, 'during') for a in rows], digits)}")
            giga = lambda arm, window: ratio(at(arm, window, "cycles"), 1e9)
            ipc = lambda arm, window: ratio(at(arm, window, "instructions"), at(arm, window, "cycles"))
            kshare = lambda arm, window: ratio(at(arm, window, "kernel"), at(arm, window, "cycles"))
            print(f"| {label(tag)} | {both(giga)} | {both(ipc)} | {both(kshare, 3)} | "
                  f"{spread([a_row(a, 'cycles') for a in rows], 0)} | {spread([a_row(a, 'kernel') for a in rows], 0)} | "
                  f"{spread([a_row(a, 'l2') for a in rows], 1)} | {spread([a_row(a, 'dtlb') for a in rows], 1)} |")
        print()

    stepped = [tag for tag in tags if any(a.get("steps") for a in pick(arms, "pace-" + tag))]
    if stepped:
        kinds = ["off cpu", "interrupts", "softirqs", "faults", "system calls", "its work"]
        print("### What the kernel did inside each long step\n")
        print("Every step of a shard past 100 µs by the wall, as a trace of titan timed it between its clock's two "
              "reads of its thread's cpu (`o180-steps.bt`), over the scan's seconds. Its wall is split into its "
              "time off its cpu, its cpu's interrupts (device interrupts, the timer and IPIs) and softirqs, its "
              "page faults and its system calls, and what is left, its work. A step is counted under the part "
              "that took the most of it, summed over the rounds; each median is a round's over its long steps, then "
              "the median of the rounds'. A "
              "step's gap is the time its thread spent since its last step or poll closed.\n")
        print("| Arm | Steps traced | Past 100 µs | Its wall's median, µs | " + " | ".join(f"Held by {k}" for k in kinds)
              + " | Median µs: " + ", ".join(kinds) + " | IPIs inside them | Past 100 µs a 10,000, by gap: "
              "under 100 µs, to 10 ms, 10 ms or more |")
        print("| --- | --- | --- | --- | " + " | ".join("---" for _ in kinds) + " | --- | --- | --- |")
        for tag in stepped:
            rows = [a["steps"]["during"] for a in pick(arms, "pace-" + tag) if a.get("steps")]
            longs = sum(r["long"] for r in rows)
            held = {k: sum(r["held_by"][k] for r in rows) for k in kinds}
            # every long step's medians, weighted by the rounds' counts
            medians = ", ".join(f"{statistics.median([r['median_us'][k] for r in rows if r['median_us'][k] is not None]):.0f}"
                                if any(r["median_us"][k] is not None for r in rows) else "-" for k in kinds)
            gaps = []
            for index in range(3):
                steps = sum(r["by_gap"][index][0] for r in rows)
                gaps.append(f"{ratio(sum(r['by_gap'][index][1] for r in rows) * 10000.0, steps) or 0:.1f} of {steps:,}")
            walls = [r["wall_median_us"] for r in rows if r["wall_median_us"] is not None]
            print(f"| {label(tag)} | {sum(r['steps'] for r in rows):,} | {longs:,} | "
                  f"{statistics.median(walls) if walls else 0:.0f} | "
                  + " | ".join(f"{held[k]:,} ({100 * held[k] / longs if longs else 0:.0f}%)" for k in kinds)
                  + f" | {medians} | {sum(r['ipis'] for r in rows):,} | {'; '.join(gaps)} |")
        print()
        # the softirq that took the most of each long step that took any, the longest system call of each
        # that made one, and who sent the shootdowns over each arm's whole trace, summed over the rounds
        print("| Arm | Long steps' top softirq (2 NET_TX, 3 NET_RX, 1 TIMER, 8 HRTIMER, 6 TASKLET, 9 RCU) | "
              "Their longest system call, by number | Shootdowns sent over the trace, by thread |")
        print("| --- | --- | --- | --- |")
        for tag in stepped:
            rows = [a["steps"]["during"] for a in pick(arms, "pace-" + tag) if a.get("steps")]
            vectors, calls, senders = {}, {}, {}
            for r in rows:
                for key, count in r["vectors"].items():
                    vectors[key] = vectors.get(key, 0) + count
                for key, count in r["calls"].items():
                    calls[key] = calls.get(key, 0) + count
                for comm, node, count in r["senders"]:
                    # a thread's name less its number, so a kind is summed over the rounds' nodes
                    name = re.sub(r"[-/]\d+$", "", comm) + (" (the node)" if node else "")
                    senders[name] = senders.get(name, 0) + count
            top = lambda counts: ", ".join(f"{k}: {v:,}" for k, v in sorted(counts.items(), key=lambda kv: -kv[1])[:5]) or "-"
            print(f"| {label(tag)} | {top(vectors)} | {top(calls)} | {top(senders)} |")
        print()


def spread(values, digits=2, scale=1.0):
    """A figure's median over the rounds and its range, as `median [low, high]`."""
    values = [v * scale for v in values if v is not None]
    if not values:
        return "-"
    fmt = f"{{:,.{digits}f}}"
    if len(values) == 1:
        return fmt.format(values[0])
    return f"{fmt.format(statistics.median(values))} [{fmt.format(min(values))}, {fmt.format(max(values))}]"


def span(values):
    """A figure's range over the rounds, or none."""
    values = [v for v in values if v is not None]
    return (min(values), max(values)) if values else None


def disjoint(one, other):
    """Whether two ranges do not overlap."""
    if one is None or other is None:
        return "-"
    return "disjoint" if one[1] < other[0] or other[1] < one[0] else "overlap"


def pick(arms, kind):
    """The arms of one kind, by round."""
    return sorted((arm for arm in arms if arm["kind"] == kind), key=lambda arm: arm["round"])


def get(arm, *path):
    """A nested figure of an arm, or none where any step is missing."""
    for key in path:
        if arm is None:
            return None
        arm = arm.get(key) if isinstance(arm, dict) else arm[key]
    return arm


def budget(before_us, during_us):
    """W7's rule: within the larger of 1.10 times alone and alone plus 0.1 ms."""
    return during_us <= max(1.10 * before_us, before_us + 100.0)


# a write's stages on the node, each the offset where it ends, in the stages file's order
STAGE_COLUMNS = ["exec_done", "write_submitted", "write_completed", "sync_issued", "sync_completed", "released",
                 "queued_to_client", "socket_written"]
# the intervals between them a report prints: a name, the stage it starts at and the one it ends at
STAGE_SPANS = [("executed", None, "exec_done"), ("staged", "exec_done", "write_submitted"),
               ("written", "write_submitted", "write_completed"), ("waited for its sync", "write_completed", "sync_issued"),
               ("synced", "sync_issued", "sync_completed"), ("released", "sync_completed", "released"),
               ("answered", "released", "socket_written"), ("on the node", None, "socket_written")]


def stage_spans(path, start_ms, end_ms):
    """Each interval of every write that arrived between two times, in microseconds, from a node's
    stages file (item 391): none where the file is not there."""
    if not os.path.exists(path):
        return None
    spans = {name: [] for name, _, _ in STAGE_SPANS}
    with open(path) as lines:
        for line in lines:
            parts = line.split()
            if len(parts) != 2 + len(STAGE_COLUMNS) or not start_ms <= int(parts[0]) < end_ms:
                continue
            at = {name: (None if value == "-" else int(value)) for name, value in zip(STAGE_COLUMNS, parts[2:])}
            for name, begin, end in STAGE_SPANS:
                first = 0 if begin is None else at[begin]
                if first is not None and at[end] is not None and at[end] >= first:
                    spans[name].append(at[end] - first)
    return spans


def stages_report(data, caps):
    """A write's time on the node, by stage, before each arm's scan and beside it (item 391)."""
    arms = [arm for arm in data["arms"] if arm.get("stages")]
    if not arms:
        return
    print("## A write's time on the node, by stage\n")
    print("Every sampled write's stages on the node (a `stage-profile` build), by when it arrived: the window "
          "before the arm's scan and beside it. Each cell is the p99 in microseconds, the median over the rounds; "
          "an interval that grows beside the scan is where the scan holds writes up.\n")
    print("| Arm | Writes before, during | " + " | ".join(f"{name}: before, during" for name, _, _ in STAGE_SPANS) + " |")
    print("| --- | --- | " + " | ".join("---" for _ in STAGE_SPANS) + " |")
    kinds = sorted({arm["kind"] for arm in arms})
    for kind in kinds:
        rows = [arm for arm in arms if arm["kind"] == kind]
        cells = [f"{statistics.median([a['stages']['before_count'] for a in rows]):,.0f}, "
                 f"{statistics.median([a['stages']['during_count'] for a in rows]):,.0f}"]
        for name, _, _ in STAGE_SPANS:
            before = [a["stages"]["before"].get(name) for a in rows]
            during = [a["stages"]["during"].get(name) for a in rows]
            before = [v for v in before if v is not None]
            during = [v for v in during if v is not None]
            cells.append(f"{statistics.median(before):,.0f}, {statistics.median(during):,.0f}" if before and during else "-")
        print(f"| {kind} | " + " | ".join(cells) + " |")
    print()


def trace_spans(path, start_ms, end_ms):
    """An arm's fsyncs and its workers' run delay between two times, from the trace of its node's host
    (`item-391-fsync.bt`, item 391): none where the file is not there.

    The trace times its fsyncs on the monotonic clock and reads the wall's second beside it once a
    second, so its fsyncs are placed on the wall to within half a second; the window is cut a second
    inside each end for it."""
    if not os.path.exists(path):
        return None
    events, seconds, offsets, holds = [], [], [], []
    with open(path) as lines:
        for line in lines:
            parts = line.split()
            if len(parts) == 3 and parts[0] in ("s", "r"):
                events.append((parts[0], int(parts[1]), int(parts[2])))
            elif len(parts) == 6 and parts[0] == "h":
                holds.append((int(parts[1]), parts[4], parts[5]))
            elif len(parts) == 12 and parts[2] == "W" and parts[7] == "K":
                wall_ms = int(parts[0]) * 1000 + 500
                offsets.append(wall_ms - int(parts[1]))
                seconds.append((wall_ms, [int(value) for value in parts[3:7] + parts[8:12]]))
    if not offsets:
        return None
    offset = statistics.median(offsets)
    first, last = start_ms + 1000, end_ms - 1000
    spans = {"kernel": [], "ring": []}
    for kind, at, us in events:
        if first <= at + offset < last:
            spans["kernel" if kind == "s" else "ring"].append(us)
    # each wait past 1 ms, by what ran on its cpu just before the waiter: a shard's executor (glommio
    # names it `unnamed-<n>`), another io-wq worker, a kworker, softirq's thread, or anything else
    held_by = {"shard": 0, "io-wq worker": 0, "kworker": 0, "ksoftirqd": 0, "other": 0}
    for at, _, before in holds:
        if first <= at + offset < last:
            kind = ("shard" if before.startswith("unnamed") else "io-wq worker" if before.startswith("iou-wrk")
                    else "kworker" if before.startswith("kworker") else "ksoftirqd" if before.startswith("ksoftirqd")
                    else "other")
            held_by[kind] += 1
    spans["held_by"] = held_by
    inside = [figures for wall_ms, figures in seconds if first <= wall_ms < last]
    secs = max(len(inside), 1)
    spans["worker_delay_ms_per_sec"] = sum(f[1] for f in inside) / 1000.0 / secs
    spans["worker_over_1ms_per_sec"] = sum(f[3] for f in inside) / secs
    spans["kworker_delay_ms_per_sec"] = sum(f[5] for f in inside) / 1000.0 / secs
    spans["kworker_over_1ms_per_sec"] = sum(f[7] for f in inside) / secs
    return spans


def traces_report(data):
    """An arm's fsyncs on the node's host, before its scan and beside it (item 391)."""
    arms = [arm for arm in data["arms"] if arm.get("trace")]
    if not arms:
        return
    print("## An fsync's time on the node's host\n")
    print("Every fdatasync the node's io-wq workers ran (`vfs_fsync_range`: the kernel's fsync, its log force "
          "and the device's flush) and every fsync from its ring's submission to its completion posted, by a "
          "trace of the node's host (`item-391-fsync.bt`), in the window before the arm's scan and beside it. "
          "A write's `synced` stage less the ring's time is what the shard's executor adds by submitting and "
          "reaping its ring. The run delay is how long the node's io-wq workers and the kworkers waited on the "
          "shards' cpus to run, in milliseconds a second. Each cell is the median over the rounds.\n")
    print("| Arm | Fsyncs a second before, during | Kernel p99 µs before, during | Ring p99 µs before, during | "
          "Workers' run delay ms/s before, during | Workers' waits past 1 ms a second | "
          "Kworkers' run delay ms/s before, during |")
    print("| --- | --- | --- | --- | --- | --- | --- |")
    for kind in sorted({arm["kind"] for arm in arms}):
        rows = [arm for arm in arms if arm["kind"] == kind]
        def pair(key):
            before = [a["trace"]["before"][key] for a in rows if a["trace"]["before"].get(key) is not None]
            during = [a["trace"]["during"][key] for a in rows if a["trace"]["during"].get(key) is not None]
            if not before or not during:
                return "-"
            return f"{statistics.median(before):,.1f}, {statistics.median(during):,.1f}"
        print(f"| {kind} | {pair('rate')} | {pair('kernel_p99')} | {pair('ring_p99')} | {pair('worker_delay_ms_per_sec')} "
              f"| {pair('worker_over_1ms_per_sec')} | {pair('kworker_delay_ms_per_sec')} |")
    print()
    # and whom the long waits beside each arm's scan waited behind, summed over the rounds, in a trace that names them
    named = [arm for arm in arms if sum(arm["trace"]["during"]["held_by"].values())]
    if not named:
        return
    kinds = list(named[0]["trace"]["during"]["held_by"])
    print("Every wait past 1 ms of an io-wq worker or a kworker on a shard's cpu, by the thread that ran on that cpu "
          "just before the waiter did, which is most often the one it waited behind; the window beside each arm's scan, "
          "summed over the rounds.\n")
    print("| Arm | Waits | " + " | ".join(kinds) + " |")
    print("| --- | --- | " + " | ".join("---" for _ in kinds) + " |")
    for kind in sorted({arm["kind"] for arm in named}):
        rows = [arm for arm in named if arm["kind"] == kind]
        total = {k: sum(a["trace"]["during"]["held_by"][k] for a in rows) for k in kinds}
        waits = sum(total.values())
        print(f"| {kind} | {waits:,} | " + " | ".join(f"{total[k]:,} ({100 * total[k] / waits:.0f}%)" for k in kinds) + " |")
    print()


def report(data):
    """Print the run's tables."""
    arms = data["arms"]
    rounds = sorted({arm["round"] for arm in arms})
    print(f"# M24's exit: {len(rounds)} round{'s' if len(rounds) != 1 else ''}, {len(arms)} arms\n")
    if data["loads"]:
        cell = spread([load["cell_secs"] for load in data["loads"]], 1)
        tagged = spread([load["tagged_secs"] for load in data["loads"]], 1)
        rows = data["loads"][0]["loaded"]
        print(f"Loads: {rows['cell_rows']:,} cell rows in {cell} s, {rows['tagged_rows']:,} tagged rows in {tagged} s.\n")
    whole = [arm for arm in arms if "scan" in arm]
    broken = [arm["label"] for arm in whole if not arm["scan"]["whole"]]
    failed = [(arm["label"], arm["failed"]) for arm in arms if arm["failed"]]
    print(f"Scans that handed out every row once: {len(whole) - len(broken)} of {len(whole)}"
          + (f"; not whole: {', '.join(broken)}" if broken else "") + ".")
    print("Cell operations answered with an error: "
          + (", ".join(f"{label} {count}" for label, count in failed) if failed else "none") + ".\n")
    pace_report(data)
    rto_report(data)
    o180_report(data)
    stages_report(data, None)
    traces_report(data)

    print("## The cell beside a scan\n")
    print("Each cell is the median over the rounds and its range. The ratio is the window beside the scan over the "
          "window before it; W7's budget is `max(1.10 x before, before + 0.1 ms)`, judged at the medians.\n")
    print("| Arm | Ops/s before | Ops during / before | Read p99 before, µs | Read p99 during, µs | Read ratio | "
          "Insert p99 before, µs | Insert p99 during, µs | Insert ratio | Budget |")
    print("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |")
    control = pick(arms, "arc-cell")
    for kind, title in KINDS:
        rows = pick(arms, kind)
        if not rows:
            continue
        verdicts = []
        for op in ("read", "insert"):
            before = statistics.median([arm[f"{op}_p99"][0] for arm in rows])
            during = statistics.median([arm[f"{op}_p99"][1] for arm in rows])
            verdicts.append(f"{op} {'within' if budget(before, during) else 'OVER'}")
        print(f"| {title} | {spread([a['ops'][0] for a in rows], 0)} | {spread([a['ops_ratio'] for a in rows])} | "
              f"{spread([a['read_p99'][0] for a in rows], 0)} | {spread([a['read_p99'][1] for a in rows], 0)} | "
              f"{spread([a['read_ratio'] for a in rows])} | {spread([a['insert_p99'][0] for a in rows], 0)} | "
              f"{spread([a['insert_p99'][1] for a in rows], 0)} | {spread([a['insert_ratio'] for a in rows])} | "
              f"{', '.join(verdicts)} |")
    print()
    print("### Against the control\n")
    print("The same ratios beside the control's, the cell alone over the same seconds of an arm: a scan arm's rise "
          "is the scan's only where its range is disjoint from the control's.\n")
    print("| Arm | Read ratio | vs control | Insert ratio | vs control | Read p99 a second, ratio | vs control | "
          "Insert p99 a second, ratio | vs control |")
    print("| --- | --- | --- | --- | --- | --- | --- | --- | --- |")
    for kind, title in KINDS:
        rows = pick(arms, kind)
        if not rows:
            continue
        # a resident arm read against the resident control where the run has one (F147)
        control = pick(arms, control_of(kind)) or pick(arms, "arc-cell")
        cells = []
        for key in ("read_ratio", "insert_ratio", "read_ratio_sec", "insert_ratio_sec"):
            mine, theirs = span([a[key] for a in rows]), span([a[key] for a in control])
            cells.append(spread([a[key] for a in rows]))
            cells.append("-" if kind in ("arc-cell", "res-ctl") else disjoint(mine, theirs))
        print(f"| {title} | " + " | ".join(cells) + " |")
    print()
    twin = pick(arms, "res-bulk")
    if twin:
        print("### Against the twin\n")
        print("A resident scan's ratios beside the twin's, the cell alone beside a paced bulk flow of the scan's rate "
              "with no Shoal in it: W7's read clause is judged here (item 391), a rise the scan's own only where its "
              "range is disjoint from the twin's. The medians' quotient is the scan's median over the twin's.\n")
        print("| Arm | Read ratio | Twin's | Quotient | vs twin | Read p99 a second, ratio | Twin's | Quotient | vs twin | "
              "Insert p99 a second, ratio | Twin's | vs twin |")
        print("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |")
        for kind in TWINNED:
            rows = pick(arms, kind)
            if not rows:
                continue
            cells = []
            for key in ("read_ratio", "read_ratio_sec"):
                mine = [a[key] for a in rows if a[key] is not None]
                theirs = [a[key] for a in twin if a[key] is not None]
                cells += [spread(mine), spread(theirs),
                          f"{statistics.median(mine) / statistics.median(theirs):.2f}" if mine and theirs else "-",
                          disjoint(span(mine), span(theirs))]
            mine = [a["insert_ratio_sec"] for a in rows]
            theirs = [a["insert_ratio_sec"] for a in twin]
            cells += [spread(mine), spread(theirs), disjoint(span(mine), span(theirs))]
            print(f"| {dict(KINDS)[kind]} | " + " | ".join(cells) + " |")
        print()

    print("## The scans\n")
    print("| Arm | Scan, s | Rows/s handed out | Rows/s read | MiB/s of bodies | Node: partitions/s | Node: MiB/s | "
          "Wire MiB/s (titan's NIC) | Pages | Asked again | Cut | Longest frame |")
    print("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |")
    for kind, title in KINDS[1:] + [(k, "alone, " + t) for k, t in ALONE]:
        # a control, or another client's cell, ran no scan of its own
        rows = [arm for arm in pick(arms, kind) if "scan" in arm]
        if not rows:
            continue
        s = [arm["scan"] for arm in rows]
        print(f"| {title} | {spread([x['secs'] for x in s], 1)} | {spread([x['rows_per_sec'] for x in s], 0)} | "
              f"{spread([x['read_per_sec'] for x in s], 0)} | {spread([x['mib_per_sec'] for x in s], 1)} | "
              f"{spread([x.get('node_partitions_per_sec') for x in s], 0)} | {spread([x.get('node_mib_per_sec') for x in s], 1)} | "
              f"{spread([x.get('wire_mib_per_sec') for x in s], 1)} | {spread([x['pages'] for x in s], 0)} | "
              f"{spread([x['asked_again'] for x in s], 0)} | {spread([x['cut'] for x in s], 0)} | "
              f"{max(x['longest_frame'] for x in s):,} |")
    print()

    print("## What a row costs, the scans alone\n")
    print("| Way | Bytes of body a row handed out | Wire bytes a row handed out | Driver cpu a row handed out, µs | "
          "Driver cpu a row read, µs | Node cpu a row read, µs | Scan steps' own cpu a row read, µs |")
    print("| --- | --- | --- | --- | --- | --- | --- |")
    for kind, title in ALONE:
        s = [arm["scan"] for arm in pick(arms, kind)]
        if not s:
            continue
        print(f"| {title} | {spread([x['bytes_per_row'] for x in s], 0)} | {spread([x.get('wire_bytes_per_row') for x in s], 0)} | "
              f"{spread([x['driver_cpu_us_per_row'] for x in s], 2)} | {spread([x['driver_cpu_us_per_read'] for x in s], 2)} | "
              f"{spread([x.get('node_cpu_us_per_read') for x in s], 2)} | "
              f"{spread([x.get('step_cpu_us_per_read') for x in s], 2)} |")
    print()

    print("## The node's own figures over each scan\n")
    print("| Arm | Scan steps | Past 100 µs by the wall, a 10,000 | Past 100 µs on their own cpu, a 10,000 | Past 1 ms | "
          "Past 10 ms | Eviction passes: resident | budget | floor | Pages shed | Abandoned | Read waits | Take waits |")
    print("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |")
    for kind, title in KINDS + [(k, "alone, " + t) for k, t in ALONE]:
        n = [arm["node"] for arm in pick(arms, kind) if arm.get("node")]
        if not n:
            continue
        print(f"| {title} | {spread([x['steps'] for x in n], 0)} | "
              f"{spread([ratio(x['past_wall'] * 10000.0, x['steps']) for x in n], 1)} | "
              f"{spread([ratio(x['past_cpu'] * 10000.0, x['steps']) for x in n], 1)} | "
              f"{sum(x['past_1ms'] for x in n):,} | {sum(x['past_10ms'] for x in n):,} | "
              f"{sum(x['resident_passes'] for x in n):,} | {sum(x['budget_passes'] for x in n):,} | "
              f"{sum(x['floor_passes'] for x in n):,} | {sum(x['shed'] for x in n):,} | {sum(x['abandoned'] for x in n):,} | "
              f"{spread([x['read_waits'] for x in n], 0)} | {spread([x['take_waits'] for x in n], 0)} |")
    print()

    print("## The link\n")
    print("Both hosts' TCP counters over each scan's seconds, a second: titan sends the scan's bytes and the cell's "
          "answers, europa the requests. The control's are the cell's alone.\n")
    print("| Arm | titan: sent MiB/s | titan: segments resent /s | titan: loss probes /s | titan: timeouts /s | "
          "europa: segments resent /s | europa: loss probes /s | europa: timeouts /s |")
    print("| --- | --- | --- | --- | --- | --- | --- | --- |")
    for kind, title in KINDS + [(k, "alone, " + t) for k, t in ALONE]:
        rows = pick(arms, kind)
        if not rows:
            continue
        cells = [spread([ratio(get(a, "titan", "tx_bytes") / 1048576.0, get(a, "titan", "secs"))
                         if get(a, "titan", "tx_bytes") is not None else None for a in rows], 1)]
        for host in ("titan", "europa"):
            for name in ("TcpRetransSegs", "TcpExtTCPLossProbes", "TcpExtTCPTimeouts"):
                cells.append(spread([ratio(get(a, host, "tcp", name), get(a, host, "secs"))
                                     if get(a, host, "tcp", name) is not None else None for a in rows], 2))
        print(f"| {title} | " + " | ".join(cells) + " |")
    print()

    print("## Every arm\n")
    print("| Arm | Ops/s b/d/a | Read p99 b/d/a, µs | Insert p99 b/d/a, µs | Scan s | Rows | Whole | Asked again | Failed |")
    print("| --- | --- | --- | --- | --- | --- | --- | --- | --- |")
    for arm in sorted(arms, key=lambda a: (a["round"], a["label"])):
        scan = arm.get("scan")
        triple = lambda values, digits=0: " / ".join(f"{v:,.{digits}f}" for v in values)
        print(f"| {arm['label']} | {triple(arm['ops'])} | {triple(arm['read_p99'])} | {triple(arm['insert_p99'])} | "
              f"{scan['secs']:.1f} | {scan['rows']:,} | {'yes' if scan['whole'] else 'NO: ' + str(scan['error'])} | "
              f"{scan['asked_again']} | {arm['failed']} |" if scan else
              f"| {arm['label']} | {triple(arm['ops'])} | {triple(arm['read_p99'])} | {triple(arm['insert_p99'])} | "
              f"- | - | - | - | {arm['failed']} |")


def main():
    args = sys.argv[1:]
    if len(args) == 2 and args[0] == "--from":
        with open(args[1]) as file:
            data = json.load(file)
    elif args:
        data = gather(args[0])
        if len(args) == 3 and args[1] == "--slim":
            with open(args[2], "w") as file:
                json.dump(data, file, indent=1, sort_keys=True)
    else:
        sys.exit(__doc__)
    if not data["arms"]:
        sys.exit("no arm's capture was found")
    report(data)


if __name__ == "__main__":
    main()
