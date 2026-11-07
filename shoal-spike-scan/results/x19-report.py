"""X19's tables, from the records its driver printed (shoal-spike-scan/results/x19/*.jsonl)

    python3 -I shoal-spike-scan/results/x19-report.py shoal-spike-scan/results/x19 > shoal-spike-scan/results/x19-report.md
    python3 -I shoal-spike-scan/results/x19-report.py slim <records> <folder>   # a set kept beside the main one

Every figure is the median over the rounds, the range beside it in brackets; a page's own figures are
first taken as the median of its repeats within a round. Spike code, thrown away with the spike.
"""

import json
import pathlib
import statistics
import sys
from collections import defaultdict


def records(folder):
    """Every record of every file in the folder, each a dict"""
    out = []
    for path in sorted(pathlib.Path(folder).glob("*.jsonl")):
        for line in path.read_text().splitlines():
            line = line.strip()
            if line.startswith("{"):
                record = json.loads(line)
                record["_file"] = path.name
                out.append(record)
    return out


def med(values):
    """The median and the range of some values, as the page's tables write them"""
    values = [v for v in values if v is not None]
    if not values:
        return "-"
    m = statistics.median(values)
    lo, hi = min(values), max(values)
    if lo == hi:
        return fmt(m)
    return f"{fmt(m)} [{fmt(lo)}, {fmt(hi)}]"


def fmt(value):
    """A number short enough for a table"""
    if isinstance(value, float):
        if value >= 100:
            return f"{value:,.0f}"
        if value >= 10:
            return f"{value:.1f}"
        return f"{value:.2f}"
    return f"{value:,}"


def scan_figure(record, name):
    """A scan class counter's growth over a record, from its figures before and after"""
    try:
        before = record["figures"]["before"]["scan"][name]
        after = record["figures"]["after"]["scan"][name]
    except (KeyError, TypeError):
        return None
    if isinstance(after, list):
        return [a - b for a, b in zip(after, before)]
    return after - before


def table(header, rows):
    """A markdown table"""
    out = ["| " + " | ".join(header) + " |", "| " + " | ".join("---" for _ in header) + " |"]
    for row in rows:
        out.append("| " + " | ".join(str(cell) for cell in row) + " |")
    return "\n".join(out)


def empty_tables(rs):
    """E1: each table's history walked whole, with and without the counters skip"""
    groups = defaultdict(list)
    for r in rs:
        if r.get("leg") == "empty":
            groups[(r["table"], r["history"], r["skip"])].append(r)
    rows = []
    for (name, history, skip), group in sorted(groups.items(), key=lambda kv: (kv[0][1], kv[0][0], kv[0][2])):
        held = lambda r: r["walk"]["held"][1] + r["walk"]["held"][2] + r["walk"]["held"][3]
        rows.append([
            name, history, "skip" if skip else "product",
            med([r["walk"]["pages"] for r in group]),
            med([held(r) for r in group]),
            med([r["walk"]["skipped"] for r in group]),
            med([r["walk"]["reads"] for r in group]),
            med([r["device_read_bytes"] / 2**20 for r in group]),
            med([r["walk"]["wall_ms"] for r in group]),
            med([r["walk"]["page_wall_us"]["p50"] for r in group]),
            med([r["walk"]["page_wall_us"]["p99"] for r in group]),
            med([r["walk"]["partitions"] for r in group]),
            med([r["walk"]["sheds"] for r in group]),
        ])
    return table(["Table", "History", "Walk", "Pages", "Pages of tablets counted held", "Skipped", "Archive reads",
                  "Device MiB", "Whole scan, ms", "Page p50, µs", "Page p99, µs", "Partitions", "Sheds"], rows)


def wide_tables(rs):
    """E2: one sorted partition's page, by state, width and size, and the cell beside it"""
    groups = defaultdict(lambda: defaultdict(list))
    for r in rs:
        if r.get("leg") == "wide":
            budget = r.get("scan_memory") or "default"
            groups[(budget, r["state"], r["width"], r["size_mib"])][r["round"]].append(r)
    rows = []
    for (budget, state, width, size), rounds in sorted(groups.items()):
        def per_round(field, scale=1.0):
            values = []
            for reps in rounds.values():
                vs = [rep.get(field) for rep in reps if rep.get(field) is not None]
                if vs:
                    values.append(statistics.median(vs) * scale)
            return med(values)
        outcomes = sorted({rep["outcome"] for reps in rounds.values() for rep in reps})
        steps_past = []
        longest = []
        for reps in rounds.values():
            for rep in reps:
                past = scan_figure(rep, "steps_past")
                if past:
                    steps_past.append(past[0])
        rows.append([
            budget, state, width, size, "/".join(outcomes),
            per_round("wall_us", 1e-3), per_round("read_us", 1e-3), per_round("held_us", 1e-3),
            per_round("encode_steps"), per_round("pieces"), per_round("drawn", 1 / 2**20),
            per_round("rss_held_bytes", 1 / 2**20), per_round("sync_max_ns", 1e-6),
            med(steps_past) if steps_past else "-",
        ])
    out = [table(["Budget", "State", "Row bytes", "MiB", "Outcome", "Page, ms", "Read, ms", "Held, ms", "Encode steps",
                  "Pieces", "Drawn, MiB", "RSS held, MiB", "Longest sync hold, ms", "Steps past 100 µs"], rows)]
    fg = defaultdict(lambda: defaultdict(list))
    for r in rs:
        if r.get("leg") == "wide_foreground":
            fg[(r.get("scan_memory") or "default", r["state"], r["size_mib"])][r["beside"]].append(r)
    rows = []
    for (budget, state, size), sides in sorted(fg.items()):
        def q(side, which, field="p99"):
            return [r["foreground"][which][field] / 1e3 for r in sides.get(side, [])]
        def ratio(which):
            alone = {r["round"]: r["foreground"][which]["p99"] for r in sides.get(False, [])}
            beside = {r["round"]: r["foreground"][which]["p99"] for r in sides.get(True, [])}
            return med([beside[k] / alone[k] for k in beside if k in alone and alone[k]])
        rows.append([
            budget, state, size, med(q(False, "gets_shard")), med(q(True, "gets_shard")), ratio("gets_shard"),
            med(q(False, "inserts_shard")), med(q(True, "inserts_shard")), ratio("inserts_shard"),
            ratio("gets"), ratio("inserts"),
            med([r["scan_pages"] for r in sides.get(True, [])]),
            med([r["sync_max_ns"] / 1e6 for r in sides.get(True, [])]),
        ])
    out.append(table(["Budget", "State", "MiB", "Shard's get p99 alone, ms", "Beside, ms", "Ratio", "Shard's insert p99 alone, ms",
                      "Beside, ms", "Ratio", "All gets' p99 ratio", "All inserts' p99 ratio", "Scan pages",
                      "Longest sync hold, ms"], rows))
    return "\n\n".join(out)


def filter_tables(rs):
    """E4: a filter that keeps nothing, by table, arm, pace and device"""
    groups = defaultdict(list)
    for r in rs:
        if r.get("leg") == "filter":
            device = "hdd" if "hdd" in r["_file"] else "optane"
            groups[(device, "unpaced" if r["unpaced"] else "paced", r["table"], r["arm"])].append(r)
    rows = []
    for (device, pace, name, arm), group in sorted(groups.items()):
        rows.append([
            device, pace, name, arm,
            med([r["walk"]["pages"] for r in group]),
            med([r["walk"]["worked_out"] for r in group]),
            med([r["walk"]["partitions"] for r in group]),
            med([r["walk"]["dropped"] for r in group]),
            med([r["walk"]["passed"] / 2**20 for r in group]),
            med([r["walk"]["page_wall_us"]["p50"] / 1e3 for r in group]),
            med([r["walk"]["page_wall_us"]["p99"] / 1e3 for r in group]),
            med([r["walk"]["page_wall_us"]["max"] / 1e3 for r in group]),
            med([r["walk"]["wall_ms"] for r in group]),
            med([r["device_read_bytes"] / 2**20 for r in group]),
            med([r["walk"]["most_drawn"] / 2**20 for r in group]),
            med([r["sync_max_ns"] / 1e6 for r in group]),
        ])
    return table(["Device", "Pace", "Table", "Arm", "Pages", "Ended by work", "Handed out", "Dropped", "Read past, MiB",
                  "Page p50, ms", "Page p99, ms", "Page max, ms", "Whole walk, ms", "Device MiB", "Most drawn, MiB",
                  "Longest sync hold, ms"], rows)


def list_tables(rs):
    """E3: each bucket's listing on a member, by pace"""
    fields = {r["bucket"]: r for r in rs if r.get("leg") == "fields"}
    groups = defaultdict(list)
    for r in rs:
        if r.get("leg") == "list":
            groups[(r["member"], r["pace"], r["all_tablets"], r["size"], r["bucket"])].append(r)
    rows = []
    for (member, pace, every, size, bucket), group in sorted(groups.items()):
        field = fields.get(bucket, {}).get("fields")
        per = lambda r, key: r[key] / r["entries"] if r["entries"] else None
        rows.append([
            member, pace, "every tablet" if every else "held tablets", bucket,
            med([r["entries"] for r in group]),
            med([r["pages"] for r in group]),
            med([per(r, "bytes") for r in group]),
            med([per(r, "device_read_bytes") for r in group]),
            field if field else "-",
            med([per(r, "device_read_bytes") / field if field and per(r, "device_read_bytes") else None for r in group]),
            med([r["entries"] / (r["wall_ms"] / 1e3) for r in group if r["wall_ms"]]),
            med([r["archived"] for r in group]),
            med([r["resident"] for r in group]),
            ", ".join(sorted({k for r in group for k in r["refused"]})) or "-",
        ])
    return table(["Member", "Pace", "Walked", "Bucket", "Entries", "Pages", "Walked bytes an entry", "Device bytes an entry",
                  "Field bytes", "Device bytes a field byte", "Entries a second", "Archived", "Resident", "Refused"], rows)


def slim(source, target):
    """Copy every record of a folder into another, its node figures cut to the counters the tables read

    A set kept as a defect's evidence beside the main one needs its page figures, not every shard's
    counters before and after, which are most of a record's bytes.
    """
    keep = ("steps_past", "steps", "longest_step_us")
    out = pathlib.Path(target)
    out.mkdir(parents=True, exist_ok=True)
    for path in sorted(pathlib.Path(source).glob("*.jsonl")):
        lines = []
        for line in path.read_text().splitlines():
            if not line.strip().startswith("{"):
                lines.append(line)
                continue
            record = json.loads(line)
            figures = record.get("figures")
            if isinstance(figures, dict):
                # each side keeps the scan class's step counters and the budget's peak alone
                record["figures"] = {
                    side: {
                        "scan": {k: v for k, v in (figures[side].get("scan") or {}).items() if k in keep},
                        "budget_peak": figures[side].get("budget_peak"),
                    }
                    for side in ("before", "after") if isinstance(figures.get(side), dict)
                }
            lines.append(json.dumps(record, separators=(",", ":")))
        (out / path.name).write_text("\n".join(lines) + "\n")


def main():
    """Every table, in the page's order, or a set slimmed"""
    if sys.argv[1] == "slim":
        slim(sys.argv[2], sys.argv[3])
        return
    rs = records(sys.argv[1])
    print("# X19's tables\n")
    print("Generated by `x19-report.py` from the records in `shoal-spike-scan/results/x19/`.\n")
    print("## E1, 4096 empty tablets\n")
    print(empty_tables(rs))
    print("\n## E2, one sorted partition past a page\n")
    print(wide_tables(rs))
    print("\n## E3, a listing of inline objects\n")
    print(list_tables(rs))
    print("\n## E4, a filter that keeps nothing\n")
    print(filter_tables(rs))


if __name__ == "__main__":
    main()
