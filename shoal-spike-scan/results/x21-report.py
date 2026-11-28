"""X21's report: declared order, priced (docs/src/future-work/scans/spikes.md, X21).

    python3 -I shoal-spike-scan/results/x21-report.py slim target/lab/x21/captures shoal-spike-scan/results/x21/cluster
    python3 -I shoal-spike-scan/results/x21-report.py report shoal-spike-scan/results/x21 > shoal-spike-scan/results/x21/report.md
    python3 -I shoal-spike-scan/results/x21-report.py report shoal-spike-scan/results/m27-index/x21 \
        --spike shoal-spike-scan/results/x21 > shoal-spike-scan/results/m27-index/report.md
    python3 -I shoal-spike-scan/results/x21-report.py report ../shoal-benchmarks/shoal-spike-scan/results/m27-exit-again/x21 \
        --before ../shoal-benchmarks/shoal-spike-scan/results/m27-exit/x21,../shoal-benchmarks/shoal-spike-scan/results/m27-exit/pages-ssd/x21 \
        > shoal-spike-scan/results/m27-exit-again/report.md

`slim` keeps of every capture what the report reads: each arm's measured inserts and reads and the nodes'
provenance. `report` reads every host's in-process records (`<host>/writes-*.jsonl`, `timed-*.jsonl`,
`pages-*.jsonl`) and the cluster's slim captures and figures, and prints every table of the record with the
three rules judged as they were written before the run (`x21/predictions.md`). With `--spike`, M27's first step's
records (F162's index on X21's harness) are set beside the spike's own, side by side on the indexed side
(`m27-index/predictions.md`). With `--before`, M27's exit again (on its fixes, 2026-11-27) is set beside the first
exit's records: each arm's `off` and `on`, an entry's cost at apply, and each layout's archived pages
(`m27-exit-again/predictions.md`). Its folders are a comma's list, a later one's file read in place of an earlier's, as
the first exit's SSD layout was run again on item 447's fix (`m27-exit/pages-ssd`).
"""

import json
import os
import statistics
import sys

# the sides of a writes leg, in the order a table prints them
SIDES = ["placed", "off", "on", "probe"]

# rule 1's p99 bound against the whole key's table: max(1.10 times, plus 0.1 ms)
def p99_bound(placed_us):
    """The p99 an indexed side may reach, in microseconds"""
    return max(1.10 * placed_us, placed_us + 100.0)


def lines(path):
    """Every record of a JSON lines file, none if it is not there"""
    if not os.path.exists(path):
        return []
    with open(path) as f:
        return [json.loads(line) for line in f if line.strip().startswith("{")]


def spread(values):
    """A median and a range, as the record prints them, from figures of each round"""
    values = [v for v in values if v is not None]
    if not values:
        return None
    return (statistics.median(values), min(values), max(values))


def fmt(triple, digits=0, scale=1.0):
    """A median and its range as text"""
    if triple is None:
        return "-"
    med, lo, hi = (v * scale for v in triple)
    return f"{med:,.{digits}f} [{lo:,.{digits}f}, {hi:,.{digits}f}]"


def overlap(a, b):
    """Whether two ranges overlap"""
    return a is not None and b is not None and a[1] <= b[2] and b[1] <= a[2]


def beside_off(on, off, placed, figure):
    """The same table without its index beside both, so a rule's gap is told apart into the index's and the placement's"""
    # no side without the index, nothing to tell apart
    if not off or off.get(figure) is None or on.get(figure) is None or placed.get(figure) is None:
        return ""
    # the index's own part, on against off, and the placement's, off against the whole key's
    index = on[figure][0] / off[figure][0]
    placing = off[figure][0] / placed[figure][0]
    return (f"; on {index:.3f} of off, ranges {'overlapping' if overlap(on[figure], off[figure]) else 'disjoint'}, "
            f"and off {placing:.3f} of placed, ranges {'overlapping' if overlap(off[figure], placed[figure]) else 'disjoint'}")


def slim(captures, out):
    """Keep of every capture each arm's measured figures and the nodes' provenance"""
    os.makedirs(out, exist_ok=True)
    for name in sorted(os.listdir(captures)):
        path = os.path.join(captures, name, "bench.json")
        if not os.path.exists(path):
            continue
        with open(path) as f:
            capture = json.load(f)
        arms = []
        for arm in capture.get("arms", []):
            for run in arm.get("runs", []):
                measured = run.get("measured") or {}
                keep = {"secs": measured.get("secs")}
                for kind in ("insert", "read", "update"):
                    figure = measured.get(kind)
                    if figure:
                        keep[kind] = {
                            "ok": figure.get("ok"),
                            "per_sec": figure.get("per_sec"),
                            "latency": figure.get("latency"),
                            "retried": figure.get("retried"),
                            "errors": figure.get("errors"),
                        }
                arms.append({"id": arm.get("id"), "workload": arm.get("workload"), "run": run.get("run"), "measured": keep})
        nodes = (capture.get("provenance") or {}).get("nodes")
        slim_capture = {"label": capture.get("label"), "complete": capture.get("complete"), "error": capture.get("error"),
                        "nodes": nodes, "arms": arms}
        with open(os.path.join(out, name + ".json"), "w") as f:
            json.dump(slim_capture, f, indent=1)
    print(f"slimmed {len(os.listdir(out))} captures into {out}")


def hosts_of(results):
    """The hosts whose in-process records are in the results"""
    return [h for h in ("europa", "titan") if os.path.isdir(os.path.join(results, h))]


def job(record, name):
    """A record's figure of its compaction jobs: the declared-order table's set, or every other table's"""
    figures = record.get(name) or [0, 0, 0]
    return figures[1] if record.get("side") != "placed" else figures[2]


def side_stats(rows, kind):
    """One side's figures over its rounds of an arm, each a median and a range"""
    writes = [r.get(f"{kind}_count") or 0 for r in rows]
    # a rewrite an entry: the entries merges read over those commits wrote, or their bytes where entries were not kept
    def rewrites(r):
        committed = r.get("committed", 0)
        if not committed:
            return None
        if r.get("merged_entries") is not None:
            return r.get("merged_entries", 0) / committed
        return r.get("merged_bytes", 0) / max(r.get("run_bytes", 0), 1)
    return {
        "rate": spread([r.get(f"{kind}_per_sec") for r in rows]),
        "p50": spread([r.get(f"{kind}_p50_us") for r in rows]),
        "p99": spread([r.get(f"{kind}_p99_us") for r in rows]),
        "get_p99": spread([r.get("get_p99_us") for r in rows]),
        "entries": spread([(r.get("new", 0) + r.get("rewritten", 0) + r.get("removed", 0)) / max(w, 1) for r, w in zip(rows, writes)]),
        "commits": spread([r.get("commits") for r in rows]),
        "commit_max": spread([r.get("commit_max_ns", 0) / 1e6 for r in rows]),
        "run_bytes": spread([r.get("run_bytes", 0) / max(r.get("committed", 0), 1) for r in rows]),
        "delta_peak": spread([r.get("delta_peak", 0) / 2**20 for r in rows]),
        # the index's commits' polls past 100 µs of their own cpu, and its longest
        "steps_past": spread([(r.get("polls_past") or [0, 0, 0])[0] for r in rows]),
        "poll_max": spread([(r.get("poll_max_cpu_ns") or [0, 0, 0])[0] / 1000.0 for r in rows]),
        # the compaction jobs' polls past 100 µs, the declared-order table's or the whole key's, and the longest
        "job_past": spread([job(r, "polls_past") for r in rows]),
        "job_max": spread([job(r, "poll_max_cpu_ns") / 1000.0 for r in rows]),
        "job_cpu": spread([job(r, "poll_cpu_ns") / max(w, 1) for r, w in zip(rows, writes)]),
        "disk": spread([r.get("disk_write_bytes", 0) / max(w, 1) for r, w in zip(rows, writes)]),
        # M27's first step: an entry's rewrites, and the most runs and open generations an index held
        "rewrites": spread([rewrites(r) for r in rows]),
        "runs_max": spread([r.get("runs_max") for r in rows]),
        "open_peak": spread([r.get("open_generations_peak") for r in rows]),
        # M27's rerun: the control task's longest stretch of fixed work in the same run, the host's floor, where kept
        "control_max": spread([(r.get("control") or [0, 0, 0, 0])[2] / 1000.0 for r in rows if r.get("control")]),
    }


def stretch_of(record):
    """A run's longest control stretch in µs: the longer of the ALU control's and, where it ran, the memory control's
    (item 434: europa's stalls are memory-wide, so M27's exit judges the step clause against the longer)"""
    controls = [record.get("control"), record.get("mem_control")]
    return max((control[2] / 1000.0 for control in controls if control), default=0.0)


def floor_of(record):
    """The bound a run's index polls are held to: 100 µs, or the longer control's longest stretch where it was longer"""
    return max(100.0, stretch_of(record)) if record.get("control") else 100.0


# the lab branch's phases of the index's work, by their mark (`spike::phase`); 0 is none marked, which a merge's
# following of its partitions runs in, since it marks none of its own
PHASES = {0: "unmarked (a merge's following among it)", 1: "a commit sealing its maps", 2: "a commit's run file made",
          4: "a commit's pages written", 6: "a commit's run finished", 8: "a commit's run saved and installed",
          10: "a commit's maps dropped", 11: "retired runs reaped", 12: "a merge chosen and its run file made",
          13: "a merge's pages written", 14: "a merge's run finished", 15: "a merge installed"}


def writes_report(results, out, spike=None):
    """The writes legs: every arm on every side, each host's, and rule 1 judged"""
    out.append("## Writes in process\n")
    out.append("A cluster of one in process, every write through a tablet group's apply. Medians over the rounds, "
               "the range in brackets. Inserts a second; latencies in microseconds.\n")
    verdicts = []
    for host in hosts_of(results):
        out.append(f"### {host}\n")
        for arm in ("insert100", "insert256", "rw50", "update100"):
            records = lines(os.path.join(results, host, f"writes-{arm}.jsonl"))
            if not records:
                continue
            kind = "update" if arm == "update100" else "insert"
            out.append(f"#### {arm}\n")
            out.append(f"| Side | Rounds | {kind}s a second | {kind} p50 | {kind} p99 | get p99 | entries a write | "
                       f"commits | commit ms, longest | run bytes an entry | delta peak MiB | commit polls past 100 µs | longest commit poll µs | "
                       f"job polls past 100 µs | longest job poll µs | job cpu ns a write | disk bytes written a write | "
                       f"rewrites an entry | most runs | most open generations | control's longest stretch µs |")
            out.append("| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |")
            by_side = {}
            for side in SIDES:
                rows = [r for r in records if r.get("side") == side]
                if not rows:
                    continue
                stats = side_stats(rows, kind)
                by_side[side] = stats
                out.append(f"| {side} | {len(rows)} | {fmt(stats['rate'])} | {fmt(stats['p50'])} | {fmt(stats['p99'])} | "
                           f"{fmt(stats['get_p99'])} | {fmt(stats['entries'], 2)} | {fmt(stats['commits'])} | {fmt(stats['commit_max'], 1)} | "
                           f"{fmt(stats['run_bytes'], 1)} | {fmt(stats['delta_peak'], 1)} | {fmt(stats['steps_past'])} | {fmt(stats['poll_max'])} | "
                           f"{fmt(stats['job_past'])} | {fmt(stats['job_max'])} | {fmt(stats['job_cpu'])} | {fmt(stats['disk'])} | "
                           f"{fmt(stats['rewrites'], 2)} | {fmt(stats['runs_max'])} | {fmt(stats['open_peak'])} | "
                           f"{fmt(stats['control_max'])} |")
            out.append("")
            # rule 1, the p99 clause at depth 32 and the saturation clause at 256, the indexed side against the whole key's
            placed, on, off = by_side.get("placed"), by_side.get("on"), by_side.get("off")
            if placed and on:
                if arm in ("insert100", "rw50", "update100"):
                    for figure in ("p99", "get_p99"):
                        if placed[figure] is None or on[figure] is None:
                            continue
                        bound = p99_bound(placed[figure][0])
                        # the clause as written: within the bound at the median and the ranges overlapping, both
                        within, overlapping = on[figure][0] <= bound, overlap(on[figure], placed[figure])
                        verdicts.append(f"- {host} {arm} {figure.replace('_', ' ')}: on {on[figure][0]:,.0f} µs against a bound of "
                                        f"{bound:,.0f} (placed {placed[figure][0]:,.0f}), {'within' if within else 'past'} it at the "
                                        f"median, ranges {'overlapping' if overlapping else 'disjoint'}: "
                                        f"**{'held' if within and overlapping else 'missed'}**{beside_off(on, off, placed, figure)}")
                        # M27's first step judges the index's part (with the user, 2026-11-20): the same bound against the
                        # table placed by its declared order without its index, the placement's own cost recorded as W8's
                        if off and off.get(figure) is not None:
                            own = p99_bound(off[figure][0])
                            own_within, own_overlapping = on[figure][0] <= own, overlap(on[figure], off[figure])
                            verdicts.append(f"  - the index's part: on {on[figure][0]:,.0f} µs against {own:,.0f} (off "
                                            f"{off[figure][0]:,.0f}), {'within' if own_within else 'past'} it at the median, ranges "
                                            f"{'overlapping' if own_overlapping else 'disjoint'}: "
                                            f"**{'held' if own_within and own_overlapping else 'missed'}**")
                if arm == "insert256":
                    share = on["rate"][0] / placed["rate"][0]
                    within, overlapping = share >= 0.90, overlap(on["rate"], placed["rate"])
                    verdicts.append(f"- {host} insert256: on {on['rate'][0]:,.0f} inserts a second, {share:.3f} of placed's "
                                    f"{placed['rate'][0]:,.0f}, {'within' if within else 'past'} 10% at the median, ranges "
                                    f"{'overlapping' if overlapping else 'disjoint'}: "
                                    f"**{'held' if within and overlapping else 'missed'}**{beside_off(on, off, placed, 'rate')}")
                    # M27's first step judges the index's part here too (with the user, 2026-11-21): the same 10% against
                    # the table placed by its declared order without its index, the placement's own cost recorded as W8's
                    if off and off.get("rate") is not None:
                        own = on["rate"][0] / off["rate"][0]
                        own_within, own_overlapping = own >= 0.90, overlap(on["rate"], off["rate"])
                        verdicts.append(f"  - the index's part: on {on['rate'][0]:,.0f} inserts a second, {own:.3f} of off's "
                                        f"{off['rate'][0]:,.0f}, {'within' if own_within else 'past'} 10% at the median, ranges "
                                        f"{'overlapping' if own_overlapping else 'disjoint'}: "
                                        f"**{'held' if own_within and own_overlapping else 'missed'}**")
                rounds = [r for r in records if r.get("side") == "on"]
                if rounds and all(r.get("control") for r in rounds):
                    # M27's rerun (with the user, 2026-11-20 and 2026-11-21): the index's longest poll over the arm's
                    # rounds held to 100 µs or the control's longest stretch of fixed work over the same rounds,
                    # whichever is longer, the host's floor; the round-by-round reading is kept beneath it
                    longest = max((r.get("poll_max_cpu_ns") or [0])[0] / 1000.0 for r in rounds)
                    floor = max(100.0, max(stretch_of(r) for r in rounds))
                    alu = max(r["control"][2] / 1000.0 for r in rounds)
                    mem = max(((r.get("mem_control") or [0, 0, 0])[2] / 1000.0 for r in rounds), default=0.0)
                    polls = sum((r.get("polls") or [0])[0] for r in rounds)
                    stretches = sum(r["control"][0] for r in rounds)
                    verdicts.append(f"- {host} {arm}: the index's longest poll over {len(rounds)} rounds, {longest:,.0f} µs, against 100 µs or "
                                    f"the longer control's longest stretch over them, whichever is longer ({floor:,.0f}; ALU {alu:,.0f}, "
                                    f"memory {mem:,.0f}): "
                                    f"{'past' if longest > floor else 'within'} it by {abs(longest - floor):,.0f} µs: "
                                    f"**{'missed' if longest > floor else 'held'}**; past 100 µs, "
                                    f"{sum((r.get('polls_past') or [0])[0] for r in rounds)} of {polls:,} index polls and "
                                    f"{sum(r['control'][1] for r in rounds)} of {stretches:,} control stretches")
                    past = [(r.get("round"), (r.get("poll_max_cpu_ns") or [0])[0] / 1000.0, floor_of(r)) for r in rounds]
                    missed = [(n, longest, floor) for n, longest, floor in past if longest > floor]
                    worst = max(longest - floor for _, longest, floor in past)
                    verdicts.append(f"  - round by round, against the same run's control: past it in {len(missed)} of {len(rounds)} rounds"
                                    + (f" ({', '.join(f'round {n} {longest:,.0f} µs against {floor:,.0f}' for n, longest, floor in missed)})"
                                       if missed else f", the nearest {-worst:,.0f} µs under it")
                                    + f"; polls past 100 µs {on['steps_past'][0]:.0f} a run, "
                                    f"the ALU control's longest {on['control_max'][0]:,.0f} µs [{on['control_max'][1]:,.0f}, {on['control_max'][2]:,.0f}]")
                    # and which phase of the index's work held each poll past 100 µs, summed over the rounds
                    by_phase = [sum((r.get("long_by_phase") or [0] * 16)[at] for r in rounds) for at in range(16)]
                    if any(by_phase):
                        verdicts.append("  - polls past 100 µs by the phase of their longest stretch: "
                                        + ", ".join(f"{PHASES.get(at, f'phase {at}')} {n}" for at, n in enumerate(by_phase) if n))
                elif on["steps_past"] is not None and placed["job_past"] is not None:
                    # the step clause as written: a commit is a step the whole key's table never takes, so any of its
                    # polls past 100 µs is one placed does not have, whatever placed's own jobs hold
                    new_steps = on["steps_past"][2] > 0
                    rounds = [r for r in records if r.get("side") == "on"]
                    with_steps = sum(1 for r in rounds if (r.get("polls_past") or [0, 0, 0])[0] > 0)
                    verdicts.append(f"- {host} {arm}: the index's commit polls past 100 µs of their own cpu {on['steps_past'][0]:.0f} a run "
                                    f"(the longest {on['poll_max'][2]:,.0f} µs, in {with_steps} of {len(rounds)} rounds), steps placed does not have: "
                                    f"**{'missed' if new_steps else 'held'}**; its table's job polls past 100 µs, those commits inside "
                                    f"them, {on['job_past'][0]:,.0f} against placed's {placed['job_past'][0]:,.0f}, the longest "
                                    f"{on['job_max'][2]:,.0f} µs against {placed['job_max'][2]:,.0f}")
    if verdicts:
        out.append("### Rule 1, judged\n")
        out.extend(verdicts)
        out.append("")
    if spike:
        against_spike(results, spike, out)


def against_spike(results, spike, out):
    """The indexed side's figures beside the spike's own on the same arms, and its own off and placed beside both"""
    out.append("### Against the spike\n")
    out.append("The indexed side (`on`) of each arm, F162's index beside X21's spike, with each run's `placed` and `off` "
               "for scale. Medians over the rounds, the range in brackets.\n")
    figures = [("rate", "a second", 0), ("p99", "p99 µs", 0), ("steps_past", "commit polls past 100 µs", 0),
               ("poll_max", "longest commit poll µs", 0), ("job_cpu", "job cpu ns a write", 0), ("rewrites", "rewrites an entry", 2),
               ("delta_peak", "delta peak MiB", 1)]
    for host in hosts_of(results):
        out.append(f"#### {host}\n")
        out.append("| Arm | Figure | spike placed | spike on | F162 placed | F162 off | F162 on | F162 on against the spike's |")
        out.append("| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |")
        for arm in ("insert100", "insert256", "rw50", "update100"):
            mine = lines(os.path.join(results, host, f"writes-{arm}.jsonl"))
            theirs = lines(os.path.join(spike, host, f"writes-{arm}.jsonl"))
            if not mine or not theirs:
                continue
            kind = "update" if arm == "update100" else "insert"
            stats = {(who, side): side_stats([r for r in records if r.get("side") == side], kind)
                     for who, records in (("spike", theirs), ("f162", mine)) for side in ("placed", "off", "on")}
            for figure, name, digits in figures:
                on, spike_on = stats[("f162", "on")][figure], stats[("spike", "on")][figure]
                ratio = f"{on[0] / spike_on[0]:.3f}" if on and spike_on and spike_on[0] else "-"
                out.append(f"| {arm} | {name} | {fmt(stats[('spike', 'placed')][figure], digits)} | {fmt(spike_on, digits)} | "
                           f"{fmt(stats[('f162', 'placed')][figure], digits)} | {fmt(stats[('f162', 'off')][figure], digits)} | "
                           f"{fmt(on, digits)} | {ratio} |")
        out.append("")


def first_lines(before, host, name):
    """A first run's records of a host's file, from the last of its folders that holds it

    # Arguments

    * `before` - The first run's folders, a comma's list, a later one read in place of an earlier
    * `host` - The host
    * `name` - The file's name
    """
    for root in reversed(before.split(",")):
        found = lines(os.path.join(root, host, name))
        if found:
            return found
    return []


def against_first(results, before, out):
    """A run's figures beside a first run's on the same arms and layouts: M27's exit again beside its first run

    # Arguments

    * `results` - This run's in-process records
    * `before` - The first run's
    * `out` - The lines printed
    """
    out.append("## Beside the first run\n")
    out.append(f"This run's figures beside the first run's (`{before}`), medians over the rounds, the range in "
               "brackets; latencies in microseconds.\n")
    figures = [("rate", "a second", 0), ("p99", "p99 µs", 0), ("get_p99", "get p99 µs", 0),
               ("steps_past", "commit polls past 100 µs", 0), ("poll_max", "longest commit poll µs", 0),
               ("job_cpu", "job cpu ns a write", 0), ("control_max", "ALU control's longest stretch µs", 0),
               ("runs_max", "most runs", 0)]
    for host in hosts_of(results):
        out.append(f"### {host}, the writes legs\n")
        out.append("| Arm | Figure | first off | first on | first on ÷ off | off | on | on ÷ off |")
        out.append("| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |")
        for arm in ("insert100", "insert256", "rw50", "update100"):
            mine = lines(os.path.join(results, host, f"writes-{arm}.jsonl"))
            theirs = first_lines(before, host, f"writes-{arm}.jsonl")
            if not mine or not theirs:
                continue
            kind = "update" if arm == "update100" else "insert"
            # each side of each run, read the same way
            stats = {(who, side): side_stats([r for r in records if r.get("side") == side], kind)
                     for who, records in (("first", theirs), ("again", mine)) for side in ("off", "on")}
            for figure, name, digits in figures:
                cells = []
                for who in ("first", "again"):
                    off, on = stats[(who, "off")][figure], stats[(who, "on")][figure]
                    ratio = f"{on[0] / off[0]:.3f}" if on and off and off[0] else "-"
                    cells += [fmt(off, digits), fmt(on, digits), ratio]
                if all(cell in ("-", fmt(None)) for cell in cells):
                    continue
                out.append(f"| {arm} | {name} | " + " | ".join(cells) + " |")
        out.append("")
        # an entry's cost at apply, timed, on the indexed side
        timed = [("first", [r for r in first_lines(before, host, "timed-insert100.jsonl") if r.get("side") == "on"]),
                 ("again", [r for r in lines(os.path.join(results, host, "timed-insert100.jsonl")) if r.get("side") == "on"])]
        if all(rows for _, rows in timed):
            ns = {who: spread([r.get("apply_ns", 0) / max(r.get("apply_timed", 0), 1) for r in rows]) for who, rows in timed}
            out.append(f"An entry's index work at apply on {host}: {fmt(ns['again'])} ns, the first run's {fmt(ns['first'])}.\n")
        out.append(f"### {host}, the pages leg's archived pages, one in flight\n")
        out.append("| Layout | Arm | first partitions a second | partitions a second | ratio | first device ms a partition | "
                   "device ms a partition | first device reads a page | device reads a page |")
        out.append("| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |")
        for layout, place in (("day", "ssd"), ("day", "mixed"), ("day", "disk"), ("sensor", "mixed")):
            runs = {}
            for who, records in (("first", first_lines(before, host, f"pages-{layout}-{place}.jsonl")),
                                 ("again", lines(os.path.join(results, host, f"pages-{layout}-{place}.jsonl")))):
                runs[who] = [r for r in records
                             if r.get("leg") == "pages" and r.get("state") == "archived" and r.get("in_flight") == 1]
            device = "disk" if place in ("mixed", "disk") else "ssd"
            for arm in sorted({r["arm"] for r in runs["again"]} | {r["arm"] for r in runs["first"]}):
                cells = {}
                for who in ("first", "again"):
                    rows = [r for r in runs[who] if r["arm"] == arm]
                    cells[who] = (spread([r.get("rows_per_sec") for r in rows]),
                                  spread([r.get(f"{device}_busy_ms", 0) / max(r.get("rows", 0), 1) for r in rows]) if rows else None,
                                  # the device's reads a page: a covering page's are its index's, which the lab's
                                  # own index counters miss on the product's index
                                  spread([r.get(f"{device}_reads", 0) / max(r.get("pages", 0), 1) for r in rows]) if rows else None)
                first, again = cells["first"], cells["again"]
                ratio = f"{again[0][0] / first[0][0]:.2f}" if again[0] and first[0] and first[0][0] else "-"
                out.append(f"| {layout}-major, {place} | {arm} | {fmt(first[0])} | {fmt(again[0])} | {ratio} | "
                           f"{fmt(first[1], 3)} | {fmt(again[1], 3)} | {fmt(first[2], 1)} | {fmt(again[2], 1)} |")
        out.append("")


def timed_report(results, out):
    """An entry's cost at apply, timed, and the probe's outcomes"""
    out.append("## An entry's cost at apply\n")
    out.append("insert100 with each apply's index work timed (two clock reads an entry, so these arms are not the "
               "writes legs' figures). The probe looks each insert's encoding up in memory alone.\n")
    out.append("| Host | Side | Rounds | ns an entry | probes absent | found | would read a page |")
    out.append("| --- | --- | ---: | ---: | ---: | ---: | ---: |")
    for host in hosts_of(results):
        records = lines(os.path.join(results, host, "timed-insert100.jsonl"))
        for side in ("on", "probe"):
            rows = [r for r in records if r.get("side") == side]
            if not rows:
                continue
            ns = spread([r.get("apply_ns", 0) / max(r.get("apply_timed", 0), 1) for r in rows])
            probes = [r.get("probe_absent", 0) + r.get("probe_found", 0) + r.get("probe_unknown", 0) for r in rows]
            share = lambda name: spread([r.get(name, 0) / p for r, p in zip(rows, probes) if p]) if any(probes) else None
            out.append(f"| {host} | {side} | {len(rows)} | {fmt(ns)} | {fmt(share('probe_absent'), 4)} | "
                       f"{fmt(share('probe_found'), 4)} | {fmt(share('probe_unknown'), 4)} |")
    out.append("")


def pages_report(results, out):
    """The pages legs: every arm of every layout, each host's, and rule 2 judged"""
    out.append("## Ordered pages in process\n")
    out.append("Pages of 100 days of a sensor, its partitions archived after two restarts, or resident before them. "
               "Device time a partition is the whole device's busy milliseconds over the partitions read, and the paced "
               "rate what the product's share of 75 ms a second would let through at it.\n")
    verdicts = []
    for host in hosts_of(results):
        out.append(f"### {host}\n")
        for layout, place in (("day", "ssd"), ("day", "mixed"), ("day", "disk"), ("sensor", "mixed")):
            records = [r for r in lines(os.path.join(results, host, f"pages-{layout}-{place}.jsonl")) if r.get("leg") == "pages"]
            if not records:
                continue
            out.append(f"#### {layout}-major, {place}\n")
            out.append("| State | Arm | In flight | Rounds | pages a second | partitions a second | page p50 µs | page p99 µs | "
                       "device reads a partition | device ms a partition | paced partitions a second | index pages a page |")
            out.append("| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |")
            keys = sorted({(r["state"], r["arm"], r["in_flight"]) for r in records}, key=lambda k: (k[0] != "resident", k[1], k[2]))
            for state, arm, in_flight in keys:
                rows = [r for r in records if (r["state"], r["arm"], r["in_flight"]) == (state, arm, in_flight)]
                device = "disk" if place in ("mixed", "disk") else "ssd"
                rate = spread([r.get("rows_per_sec") for r in rows])
                reads = spread([r.get(f"{device}_reads", 0) / max(r.get("rows", 0), 1) for r in rows])
                busy = spread([r.get(f"{device}_busy_ms", 0) / max(r.get("rows", 0), 1) for r in rows])
                paced = spread([75.0 / (r.get(f"{device}_busy_ms", 0) / max(r.get("rows", 0), 1)) if r.get(f"{device}_busy_ms") else None for r in rows])
                index = spread([r.get("index_page_reads", 0) / max(r.get("pages", 0), 1) for r in rows])
                out.append(f"| {state} | {arm} | {in_flight} | {len(rows)} | {fmt(spread([r.get('pages_per_sec') for r in rows]), 1)} | "
                           f"{fmt(rate)} | {fmt(spread([r.get('page_p50_us') for r in rows]))} | {fmt(spread([r.get('page_p99_us') for r in rows]))} | "
                           f"{fmt(reads, 2)} | {fmt(busy, 3)} | {fmt(paced)} | {fmt(index, 1)} |")
                missing = sum(r.get("missing", 0) for r in rows)
                if missing:
                    verdicts.append(f"- {host} {layout} {place} {state} {arm}@{in_flight}: {missing} partitions missing")
                # rule 2: a non-covering page of archived partitions on a disk, day-major, one page in flight
                if layout == "day" and place in ("mixed", "disk") and state == "archived" and arm in ("each", "planned") and in_flight == 1:
                    slow = rate is not None and rate[0] < 1000
                    verdicts.append(f"- {host} day-major {place} {arm}@1: {rate[0]:,.0f} partitions a second: "
                                    f"{'slow, rule 2 met' if slow else 'not slow'}")
            out.append("")
    if verdicts:
        out.append("### Rule 2, judged\n")
        out.extend(verdicts)
        out.append("")


def cluster_report(results, out):
    """The side cluster's side-rounds: each table's inserts and mixture, the index off and on"""
    cluster = os.path.join(results, "cluster")
    if not os.path.isdir(cluster):
        return
    out.append("## On the side cluster\n")
    out.append("Medians over the side-rounds of each table's arm, the range in brackets; latencies in milliseconds.\n")
    figures = {}
    for name in sorted(os.listdir(cluster)):
        if not name.endswith(".json"):
            continue
        with open(os.path.join(cluster, name)) as f:
            capture = json.load(f)
        parts = name[:-5].split("-")
        if len(parts) < 4 or parts[3] not in ("Placed", "Ordered"):
            continue
        side, table = parts[2], parts[3]
        for arm in capture["arms"]:
            measured = arm["measured"]
            for kind in ("insert", "read"):
                figure = measured.get(kind)
                # a kind the arm made none of, an insert arm's reads, is no row
                if not figure or not figure.get("latency") or not figure.get("ok"):
                    continue
                key = (arm["workload"], kind, table, side)
                figures.setdefault(key, []).append((figure["per_sec"], figure["latency"]["p50_ms"], figure["latency"]["p99_ms"]))
    out.append("| Workload | Kind | Table | Index | Side-rounds | a second | p50 ms | p99 ms |")
    out.append("| --- | --- | --- | --- | ---: | ---: | ---: | ---: |")
    verdicts = []
    for key in sorted(figures):
        rows = figures[key]
        out.append(f"| {key[0]} | {key[1]} | {key[2]} | {key[3]} | {len(rows)} | {fmt(spread([r[0] for r in rows]))} | "
                   f"{fmt(spread([r[1] for r in rows]), 2)} | {fmt(spread([r[2] for r in rows]), 2)} |")
    for workload in ("insert100", "rw50"):
        for kind in ("insert", "read"):
            placed = figures.get((workload, kind, "Placed", "on"))
            ordered = figures.get((workload, kind, "Ordered", "on"))
            if not placed or not ordered:
                continue
            p_placed, p_ordered = spread([r[2] for r in placed]), spread([r[2] for r in ordered])
            bound = p99_bound(p_placed[0] * 1000.0) / 1000.0
            # the clause as written: within the bound at the median and the ranges overlapping, both
            within, overlapping = p_ordered[0] <= bound, overlap(p_ordered, p_placed)
            # a range wholly below the whole key's misses the clause as written, and is said to lie below, never above
            below = "" if overlapping or p_ordered[2] >= p_placed[1] else " as written, the indexed side's range wholly below Placed's"
            verdicts.append(f"- {workload} {kind} p99, index on: Ordered {p_ordered[0]:.2f} ms against a bound of {bound:.2f} "
                            f"(Placed {p_placed[0]:.2f}), {'within' if within else 'past'} it at the median, ranges "
                            f"{'overlapping' if overlapping else 'disjoint'}: **{'held' if within and overlapping else 'missed'}**{below}")
            # and the same table with its index off, the cluster's control for the placement alone
            unindexed = figures.get((workload, kind, "Ordered", "off"))
            if unindexed:
                p_off = spread([r[2] for r in unindexed])
                verdicts.append(f"  - Ordered with its index off {p_off[0]:.2f} ms: on {p_ordered[0] / p_off[0]:.3f} of it, ranges "
                                f"{'overlapping' if overlap(p_ordered, p_off) else 'disjoint'}")
    out.append("")
    if verdicts:
        out.append("### Rule 1 on the cluster, judged\n")
        out.extend(verdicts)
        out.append("")
    # every node's figures as its journal had them at the end of each side-round
    out.append("### The nodes' index figures at each side-round's end\n")
    out.append("The polls are timed by their own cpu: a commit's, then each table's compaction jobs, the commits inside "
               "Ordered's, so Placed's jobs are the same cluster's control.\n")
    out.append("| Side-round | Host | Mode | commits | committed | merges | delta peak MiB | commit polls past 100 µs | "
               "longest commit poll µs | Ordered's job polls past | longest ms | Placed's job polls past | longest ms |")
    out.append("| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |")
    for name in sorted(os.listdir(cluster)):
        if "-figures-" not in name:
            continue
        with open(os.path.join(cluster, name)) as f:
            text = f.read().strip()
        if not text:
            continue
        mode = text.split("mode=")[1].split()[0] if "mode=" in text else "?"
        body = json.loads(text[text.index("{"):])
        prefix, host = name[:-4].split("-figures-")
        # the poll sets: 0 the index's commits, 1 the declared-order table's jobs, 2 every other table's
        past = body.get("polls_past") or [0, 0, 0]
        longest = body.get("poll_max_cpu") or [0, 0, 0]
        out.append(f"| {prefix} | {host} | {mode} | {body.get('commits')} | {body.get('committed')} | {body.get('merges')} | "
                   f"{body.get('delta_peak', 0) / 2**20:.1f} | {past[0]} | {longest[0] / 1000.0:,.0f} | {past[1]:,} | "
                   f"{longest[1] / 1e6:.1f} | {past[2]:,} | {longest[2] / 1e6:.1f} |")
    out.append("")


def report(results, spike=None, before=None):
    """Every table of the record, and with a spike's records the indexed side beside them, or with a first run's
    records this run beside them"""
    if before:
        title = "# M27's exit again: the record's tables\n"
    else:
        title = "# M27's first step: the record's tables\n" if spike else "# X21: the record's tables\n"
    beside = f", beside the spike's `{spike}`" if spike else (f", beside the first run's `{before}`" if before else "")
    out = [title, f"From `{results}`, by `x21-report.py`" + beside + ".\n"]
    writes_report(results, out, spike)
    timed_report(results, out)
    pages_report(results, out)
    cluster_report(results, out)
    if before:
        against_first(results, before, out)
    print("\n".join(out))


if __name__ == "__main__":
    if len(sys.argv) >= 2 and sys.argv[1] == "slim" and len(sys.argv) == 4:
        slim(sys.argv[2], sys.argv[3])
    elif len(sys.argv) == 3 and sys.argv[1] == "report":
        report(sys.argv[2])
    elif len(sys.argv) == 5 and sys.argv[1] == "report" and sys.argv[3] == "--spike":
        report(sys.argv[2], sys.argv[4])
    elif len(sys.argv) == 5 and sys.argv[1] == "report" and sys.argv[3] == "--before":
        report(sys.argv[2], before=sys.argv[4])
    else:
        print(__doc__)
        sys.exit(2)
