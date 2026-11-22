"""Item 434: what the order index's long polls and both controls' long stretches met on europa, read from a trace leg

    python3 -I shoal-spike-scan/results/i434-report.py --records <folder> --trace <folder> [--binary <x21>] > report.md

`--records` is a host's fetched records (`writes`-shaped `.jsonl` lines and `host.log`, whose LONGPOLL and CTRLLONG
lines carry each long window's cpu and monotonic times under the run header they follow). `--trace` is the host's
trace folder: per run tag, the bpftrace output (`.trace`), the shards' cpus, the SMI counts each second (`.smi`, with
`.smi-start`) and the APU's clocks each second (`.clocks`). `--binary` names the driver, so a timer sample's user
address is named by the function it fell in.

Every window is classified once: by the kernel event on its cpu covering most of what it took past its work, by a
switch off its cpu, by a second whose SMI count moved, or as uncovered: a stall no event on the cpu explains.
"""
import argparse
import bisect
import collections
import glob
import json
import os
import re
import statistics
import subprocess
import sys

# a window's own work, ns, below which nothing is a stall: a gap between two clock reads is a few µs of entries
GAP_WORK_NS = 5_000
# an event counts as covering a window where it overlaps at least this share of what the window took past its work
COVER_SHARE = 0.5
# an address at or above this is the kernel's
KERNEL_FLOOR = 0xFFFF_8000_0000_0000
# a run header in host.log, its tracer and its tag
HEADER = re.compile(r"^== \S+ \[(\w+) (\S+)\]")
FIELD = re.compile(r"(\w+)=(\S+)")


def parse_args():
    """The command line"""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--records", required=True, help="a host's fetched records and host.log")
    parser.add_argument("--trace", required=True, help="the host's trace folder")
    parser.add_argument("--binary", help="the driver, to name a sample's user address")
    return parser.parse_args()


def load_records(folder):
    """Every record of the trace and pin legs, by its run's tag as host.sh names it, each with the group it is read
    in: its side in a trace leg, its pin in a pin leg"""
    records = {}
    for path in sorted(glob.glob(os.path.join(folder, "*.jsonl"))):
        name = os.path.basename(path)[:-len(".jsonl")]
        if not (name.startswith("trace-") or name.startswith("pin-")):
            continue
        with open(path) as lines:
            for line in lines:
                line = line.strip()
                if not line:
                    continue
                record = json.loads(line)
                if name.startswith("trace-"):
                    mode = name[len("trace-"):]
                    tag = f"r{record['round']}-{record['side']}-{mode}"
                    group = record["side"]
                else:
                    # a pin leg's runs carry the probes, the index on
                    pin = name[len("pin-"):]
                    tag = f"r{record['round']}-pin-{pin}"
                    mode, group = "probes", f"pin {pin}"
                record["_mode"], record["_tag"], record["_group"] = mode, tag, group
                records[tag] = record
    return records


def load_windows(folder):
    """Every long poll's gap and long control stretch in host.log, by the tag of the run it was logged in"""
    windows = collections.defaultdict(list)
    tag = None
    with open(os.path.join(folder, "host.log"), errors="replace") as log:
        for line in log:
            header = HEADER.match(line)
            if header:
                tag = header.group(2)
                continue
            if tag is None or not (line.startswith("LONGPOLL ") or line.startswith("CTRLLONG ")):
                continue
            fields = dict(FIELD.findall(line))
            if line.startswith("LONGPOLL "):
                # the poll's longest gap between two reads of its step's clock, where its stall lay
                window = {"kind": "index", "cpu": int(fields["on"]), "start": int(fields["gap_start"]),
                          "end": int(fields["gap_end"]), "own": int(fields["cpu"]), "work": GAP_WORK_NS,
                          "gap": int(fields["gap"]), "phase": int(fields["gap_phase"]),
                          "switches": int(fields["vcsw"]) + int(fields["ivcsw"])}
            else:
                window = {"kind": fields["kind"], "cpu": int(fields["on"]), "start": int(fields["start"]),
                          "end": int(fields["end"]), "own": int(fields["cpu"]), "work": None, "switches": None}
            windows[tag].append(window)
    return windows


class Trace:
    """One run's bpftrace output: its events and switches by cpu, its samples, its start"""

    def __init__(self, path):
        self.began = None
        self.events = collections.defaultdict(list)
        self.switches = collections.defaultdict(list)
        self.samples = collections.defaultdict(list)
        self.lost = 0
        if not os.path.exists(path):
            return
        with open(path, errors="replace") as lines:
            for line in lines:
                parts = line.split()
                if not parts:
                    continue
                kind = parts[0]
                if kind == "B" and len(parts) == 2:
                    self.began = int(parts[1])
                elif kind == "E" and len(parts) == 6:
                    # E <kind> <cpu> <what> <start> <ns>
                    self.events[int(parts[2])].append((int(parts[4]), int(parts[5]), parts[1], parts[3]))
                elif kind == "F" and len(parts) >= 6:
                    # F <timer|hrtimer> <cpu> <start> <ns> <function>
                    self.events[int(parts[2])].append((int(parts[3]), int(parts[4]), parts[1], parts[5]))
                elif kind == "W" and len(parts) == 5:
                    self.switches[int(parts[1])].append(int(parts[2]))
                elif kind == "S" and len(parts) == 5:
                    self.samples[int(parts[1])].append((int(parts[3]), int(parts[4], 16)))
                elif line.startswith("Lost"):
                    self.lost += int(re.findall(r"\d+", line)[0])
        for held in (self.events, self.switches, self.samples):
            for cpu in held:
                held[cpu].sort()
        # a samples program prints no start of its own: its first sample is where it began
        if self.began is None and self.samples:
            self.began = min(held[0][0] for held in self.samples.values() if held)

    def overlapping(self, cpu, start, end):
        """The events on a cpu overlapping a window, each with the nanoseconds it overlaps"""
        found = []
        for began, took, kind, what in self.events.get(cpu, []):
            if began > end:
                break
            overlap = min(end, began + took) - max(start, began)
            if overlap > 0:
                found.append((overlap, kind, what, took))
        return found

    def switched(self, cpu, start, end):
        """Whether a switch on a cpu lies inside a window"""
        times = self.switches.get(cpu, [])
        at = bisect.bisect_left(times, start)
        return at < len(times) and times[at] <= end

    def sampled(self, cpu, start, end):
        """The samples on a cpu inside a window"""
        held = self.samples.get(cpu, [])
        at = bisect.bisect_left(held, (start, 0))
        found = []
        while at < len(held) and held[at][0] <= end:
            found.append(held[at][1])
            at += 1
        return found


def load_smis(trace, tag):
    """The seconds of a run whose SMI count moved on some cpu, as monotonic ranges, and the SMIs counted"""
    path, start_path = os.path.join(trace, f"{tag}.smi"), os.path.join(trace, f"{tag}.smi-start")
    if not (os.path.exists(path) and os.path.exists(start_path)):
        return None, 0
    with open(start_path) as held:
        started = int(held.read().strip())
    moved, total = [], 0
    with open(path) as lines:
        for line in lines:
            parts = line.strip().split(",")
            if len(parts) < 3 or line.startswith("#"):
                continue
            try:
                at, count = float(parts[0]), int(float(parts[2] or 0))
            except ValueError:
                continue
            total += count
            if count:
                end = started + int(at * 1e9)
                moved.append((end - 1_000_000_000, end, parts[1]))
    return moved, total


def load_clocks(trace, tag):
    """A run's APU clock readings each second: the changes of its memory and SoC clocks, and the readings"""
    path = os.path.join(trace, f"{tag}.clocks")
    if not os.path.exists(path):
        return None
    readings = []
    with open(path) as lines:
        for line in lines:
            parts = line.split()
            if len(parts) >= 2:
                readings.append((int(parts[0]), dict(FIELD.findall(line))))
    changes = sum(1 for (_, a), (_, b) in zip(readings, readings[1:])
                  if a.get("mclk") != b.get("mclk") or a.get("socclk") != b.get("socclk"))
    return {"readings": len(readings), "changes": changes,
            "mclk": collections.Counter(r.get("mclk") for _, r in readings),
            "socclk": collections.Counter(r.get("socclk") for _, r in readings)}


class Symbols:
    """A driver's functions by address, from its symbol table, for a sample's user address"""

    def __init__(self, binary):
        self.starts, self.names, self.segments = [], [], []
        if not binary or not os.path.exists(binary):
            return
        # its loaded segments, each a file offset and the address nm names it by, which differ in a PIE
        headers = subprocess.run(["readelf", "-lW", binary], capture_output=True, text=True).stdout
        for line in headers.splitlines():
            parts = line.split()
            if parts and parts[0] == "LOAD":
                self.segments.append((int(parts[1], 16), int(parts[2], 16), int(parts[4], 16)))
        out = subprocess.run(["nm", "-C", "--defined-only", "-n", binary], capture_output=True, text=True).stdout
        for line in out.splitlines():
            parts = line.split(" ", 2)
            if len(parts) == 3 and parts[1] in "tTwW":
                self.starts.append(int(parts[0], 16))
                self.names.append(parts[2])

    def name(self, address, maps):
        """The function an address of the driver's lies in, by the maps its run kept, or where else it lies"""
        for low, high, offset, path in maps:
            if low <= address < high:
                if not path.endswith("/x21") or not self.starts:
                    return os.path.basename(path) or "anonymous"
                file_offset = address - low + offset
                virtual = next((file_offset - start + vaddr for start, vaddr, size in self.segments
                                if start <= file_offset < start + size), file_offset)
                at = bisect.bisect_right(self.starts, virtual) - 1
                return self.names[at][:80] if at >= 0 else "x21"
        return "unmapped"


def load_maps(trace, tag):
    """The executable ranges a run's driver had mapped, each with its file offset and path"""
    path = os.path.join(trace, f"{tag}.maps")
    ranges = []
    if not os.path.exists(path):
        return ranges
    with open(path) as lines:
        for line in lines:
            parts = line.split()
            if len(parts) >= 5 and "x" in parts[1]:
                low, high = (int(value, 16) for value in parts[0].split("-"))
                ranges.append((low, high, int(parts[2], 16), parts[5] if len(parts) > 5 else ""))
    return ranges


def ccd(cpu):
    """Europa's CCD a cpu is on: cores 0-7 and their siblings 16-23 on the first, the rest on the second"""
    return 0 if cpu % 16 < 8 else 1


def load_probes(trace, tag):
    """A probes run's probes: each one's kind, cpu, run and gaps past its bound, on the monotonic clock"""
    probes = []
    for path in sorted(glob.glob(os.path.join(trace, f"{tag}.probe-*"))):
        with open(path) as lines:
            head = lines.readline().split()
            if len(head) < 7 or head[0] != "P":
                continue
            gaps = [tuple(int(value) for value in line.split()[1:3]) for line in lines if line.startswith("G ")]
        probes.append({"kind": head[1], "cpu": int(head[2]), "began": int(head[3]), "ended": int(head[4]),
                       "stretches": int(head[5]), "longest": int(head[6]), "gaps": gaps,
                       "starts": [gap[0] for gap in gaps]})
    return probes


def probe_overlaps(probe, start, end, slack=10_000):
    """Whether a probe kept a gap overlapping a window, give or take a little"""
    at = bisect.bisect_left(probe["starts"], start - 1_000_000)
    while at < len(probe["gaps"]) and probe["gaps"][at][0] <= end + slack:
        low, high = probe["gaps"][at]
        if low - slack <= end and start <= high + slack:
            return True
        at += 1
    return False


def probe_verdict(window, probes):
    """What the probes on other cpus met while a window ran: memory on both CCDs, memory on one, every cpu, or none"""
    mem = {ccd(probe["cpu"]) for probe in probes if probe["kind"] == "mem"
           and probe_overlaps(probe, window["start"], window["end"])}
    alu = any(probe["kind"] == "alu" and probe_overlaps(probe, window["start"], window["end"]) for probe in probes)
    if alu:
        return "a register probe stalled too: every cpu"
    if len(mem) == 2:
        return "both CCDs' memory probes stalled"
    if mem:
        return f"CCD{mem.pop()}'s memory probe alone stalled"
    return "no probe stalled"


def classify(window, trace, smis, work):
    """What a long window met: the event kind covering most of its excess, a switch, an SMI's second, or nothing"""
    length = window["end"] - window["start"]
    excess = max(1, length - work)
    found = trace.overlapping(window["cpu"], window["start"], window["end"])
    # an interrupt, a softirq, a vector, a timer or task work run on the thread is a cause; a syscall of the thread's
    # own is its own work, which a stall lands in as it lands anywhere else
    by_kind = collections.Counter()
    in_syscall = 0
    for overlap, kind, what, _ in found:
        if kind == "sys":
            in_syscall = max(in_syscall, overlap)
            continue
        by_kind[kind if kind not in ("hard", "soft") else f"{kind} {what}"] += overlap
    top = by_kind.most_common(1)
    if top and top[0][1] >= COVER_SHARE * excess:
        return f"event: {top[0][0]}", found
    if smis and any(low <= window["end"] and window["start"] <= high for low, high, _ in smis):
        return "an SMI's second", found
    if trace.switched(window["cpu"], window["start"], window["end"]):
        return "uncovered, a switch inside it", found
    if in_syscall >= COVER_SHARE * excess:
        return "uncovered, inside a syscall of its own", found
    return "uncovered", found


def per_second(count, ns):
    """A count a second of some nanoseconds of cpu"""
    return count / (ns / 1e9) if ns else float("nan")


def main():
    args = parse_args()
    records, windows = load_records(args.records), load_windows(args.records)
    symbols = Symbols(args.binary)
    out = sys.stdout
    out.write("# Item 434's trace on europa\n\n")
    # the rates each run's own figures give, over its measured window, by tracer and side
    out.write("## Long polls and long stretches a second of their own cpu\n\n")
    out.write("Over each run's measured window, from the driver's own figures: the index's commit and merge polls past "
              "100 µs, and each control's stretches past 100 µs, a second of each's own cpu.\n\n")
    out.write("| Tracer | Side or pin | Runs | Index polls past 100 µs | a cpu-second | ALU control past | a cpu-second "
              "| Memory control past | a cpu-second | Memory control's mean stretch, µs |\n")
    out.write("| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |\n")
    groups = collections.defaultdict(list)
    for record in records.values():
        groups[(record["_mode"], record["_group"])].append(record)
    for (mode, side), rows in sorted(groups.items()):
        index_past = sum(row["polls_past"][0] for row in rows)
        index_cpu = sum(row["poll_cpu_ns"][0] for row in rows)
        alu = [sum(row["control"][at] for row in rows) for at in range(4)]
        mem = [sum(row.get("mem_control", [0, 0, 0, 0])[at] for row in rows) for at in range(4)]
        mean = mem[3] / mem[0] / 1000 if mem[0] else float("nan")
        out.write(f"| {mode} | {side} | {len(rows)} | {index_past} | {per_second(index_past, index_cpu):.2f} | "
                  f"{alu[1]} | {per_second(alu[1], alu[3]):.2f} | {mem[1]} | {per_second(mem[1], mem[3]):.2f} | "
                  f"{mean:.1f} |\n")
    # every long window of the traced runs, classified by what its cpu's events say it met
    out.write("\n## What each long window met, in the runs traced for events\n\n")
    out.write(f"Each window is an index poll's longest gap between two reads of its step's clock (its work taken as "
              f"{GAP_WORK_NS // 1000} µs), or a control's long stretch (its work its kind's mean). An event covers it "
              f"where it overlaps at least {COVER_SHARE:.0%} of what the window took past its work. Windows before "
              f"the tracer began are left out.\n\n")
    verdicts = collections.defaultdict(collections.Counter)
    covering = collections.defaultdict(list)
    lost = 0
    clock_rows = []
    sample_rows = collections.defaultdict(collections.Counter)
    sample_kinds = collections.defaultdict(collections.Counter)
    probe_verdicts = collections.defaultdict(collections.Counter)
    probe_rows = []
    for tag, record in sorted(records.items()):
        trace = Trace(os.path.join(args.trace, f"{tag}.trace"))
        lost += trace.lost
        clocks = load_clocks(args.trace, tag)
        if clocks:
            clock_rows.append((tag, clocks))
        if record["_mode"] == "probes":
            # every long window of a probes run held against the probes on other cpus at the same moment
            probes = load_probes(args.trace, tag)
            began = max((probe["began"] for probe in probes), default=None)
            for window in windows.get(tag, []):
                if began is not None and window["start"] >= began:
                    probe_verdicts[(record["_group"], window["kind"])][probe_verdict(window, probes)] += 1
            probe_rows.append((tag, probes))
            continue
        if record["_mode"] not in ("events", "samples") or trace.began is None:
            continue
        smis, _ = load_smis(args.trace, tag)
        maps = load_maps(args.trace, tag)
        alu_work = record["control"][3] / record["control"][0] if record["control"][0] else 20_000
        mem = record.get("mem_control", [0, 0, 0, 0])
        mem_work = mem[3] / mem[0] if mem[0] else 20_000
        for window in windows.get(tag, []):
            if window["start"] < trace.began:
                continue
            work = {"index": GAP_WORK_NS, "alu": alu_work, "mem": mem_work}[window["kind"]]
            key = (record["_group"], window["kind"])
            if record["_mode"] == "events":
                verdict, found = classify(window, trace, smis, work)
                verdicts[key][verdict] += 1
                covering[key].extend(sorted(found, reverse=True)[:3])
            else:
                for address in trace.sampled(window["cpu"], window["start"], window["end"]):
                    where = "kernel" if address >= KERNEL_FLOOR else "user"
                    sample_kinds[key][where] += 1
                    if where == "user":
                        sample_rows[key][symbols.name(address, maps)] += 1
    out.write("| Side | Window | Windows | " + " | ".join(["Verdict"]) + " |\n| --- | --- | ---: | --- |\n")
    for key in sorted(verdicts):
        total = sum(verdicts[key].values())
        text = "; ".join(f"{name} {count}" for name, count in verdicts[key].most_common())
        out.write(f"| {key[0]} | {key[1]} | {total} | {text} |\n")
    out.write(f"\nEvents the tracer lost: {lost}.\n")
    # the events that overlapped the long windows most, by kind
    out.write("\n## The events overlapping the long windows most\n\n")
    out.write("| Side | Window | Event | Overlaps | Most overlapped, µs | Longest, µs |\n| --- | --- | --- | ---: | ---: | ---: |\n")
    for key in sorted(covering):
        by_kind = collections.defaultdict(list)
        for overlap, kind, what, took in covering[key]:
            by_kind[kind if kind not in ("hard", "soft") else f"{kind} {what}"].append((overlap, took))
        for kind, held in sorted(by_kind.items(), key=lambda item: -max(o for o, _ in item[1])):
            out.write(f"| {key[0]} | {key[1]} | {kind} | {len(held)} | {max(o for o, _ in held) / 1000:.1f} | "
                      f"{max(t for _, t in held) / 1000:.1f} |\n")
    # what the probes on spare cpus met at the moment of each long window, in the probes runs
    out.write("\n## What the probes met beside each long window, in the probes runs\n\n")
    out.write("A memory probe chases dependent loads through 64 MiB on a spare cpu of each CCD, and a register probe "
              "multiplies beside it, each timed continuously; a probe stalled with a window where it kept a gap "
              "overlapping it.\n\n")
    out.write("| Side | Window | Windows | Probes |\n| --- | --- | ---: | --- |\n")
    for key in sorted(probe_verdicts):
        total = sum(probe_verdicts[key].values())
        text = "; ".join(f"{name} {count}" for name, count in probe_verdicts[key].most_common())
        out.write(f"| {key[0]} | {key[1]} | {total} | {text} |\n")
    # the probes' own gaps: how often each met a stall, and how often one CCD's met it with the other's
    out.write("\n## The probes' own gaps\n\n")
    out.write("| Run | Probe | Seconds | Gaps past its bound | a second | past 50 µs | past 100 µs | Longest, µs | "
              "With the other CCD's memory probe |\n| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |\n")
    for tag, probes in probe_rows:
        for probe in probes:
            seconds = (probe["ended"] - probe["began"]) / 1e9
            lengths = [high - low for low, high in probe["gaps"]]
            others = [other for other in probes if other["kind"] == "mem" and ccd(other["cpu"]) != ccd(probe["cpu"])]
            together = sum(1 for low, high in probe["gaps"]
                           if any(probe_overlaps(other, low, high) for other in others)) if probe["kind"] == "mem" else 0
            out.write(f"| {tag} | {probe['kind']} on {probe['cpu']} | {seconds:.0f} | {len(lengths)} | "
                      f"{len(lengths) / seconds if seconds else 0:.2f} | {sum(1 for n in lengths if n > 50_000)} | "
                      f"{sum(1 for n in lengths if n > 100_000)} | {probe['longest'] / 1000:.0f} | "
                      f"{together if probe['kind'] == 'mem' else '-'} |\n")
    # where the timer samples inside the long windows found each shard
    out.write("\n## Timer samples inside the long windows\n\n")
    out.write("| Side | Window | In the kernel | In user code | User code's functions, most sampled first |\n"
              "| --- | --- | ---: | ---: | --- |\n")
    for key in sorted(set(sample_kinds) | set(sample_rows)):
        functions = "; ".join(f"{name} {count}" for name, count in sample_rows[key].most_common(6))
        out.write(f"| {key[0]} | {key[1]} | {sample_kinds[key]['kernel']} | {sample_kinds[key]['user']} | "
                  f"{functions} |\n")
    # the APU's clocks each second over every run that read them
    out.write("\n## The APU's clocks each second\n\n")
    out.write("| Run | Readings | Changes of the memory or SoC clock | Memory clock | SoC clock |\n"
              "| --- | ---: | ---: | --- | --- |\n")
    for tag, clocks in clock_rows:
        mclk = ", ".join(f"{level} {count}" for level, count in clocks["mclk"].most_common())
        soc = ", ".join(f"{level} {count}" for level, count in clocks["socclk"].most_common())
        out.write(f"| {tag} | {clocks['readings']} | {clocks['changes']} | {mclk} | {soc} |\n")
    # the SMIs counted
    out.write("\n## SMIs\n\n")
    for tag in sorted(records):
        moved, total = load_smis(args.trace, tag)
        if moved is not None:
            out.write(f"- {tag}: {total} SMIs counted on the shards' cpus, in {len(moved)} cpu-seconds\n")
    # the long index polls' gaps by the phase they ended in
    out.write("\n## The index's long polls' gaps by phase\n\n")
    phases = collections.Counter()
    gaps = []
    for tag, held in windows.items():
        for window in held:
            if window["kind"] == "index":
                phases[window["phase"]] += 1
                gaps.append(window["gap"] / 1000)
    if gaps:
        out.write(f"{len(gaps)} long polls over every run; their longest gap {statistics.median(gaps):.0f} µs at the "
                  f"median, {max(gaps):.0f} at most; by the phase the gap ended in: "
                  + ", ".join(f"{phase}: {count}" for phase, count in sorted(phases.items())) + "\n")


if __name__ == "__main__":
    main()
