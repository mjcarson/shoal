#!/usr/bin/env python3
"""X25's report: what x25-lab.sh's rounds measured, as x25-report.md

    python3 -I shoal-spike-lane/results/x25-report.py ../shoal-benchmarks/shoal-spike-lane/results/x25

Every figure is the median of the rounds, the lowest and the highest in brackets, as X24's report
gives them. A cell that failed a write or a read, missed one, or read back wrong is set apart and
counted in no figure; a cell whose holder waited on its ring counts, marked apply-bound, since
that is what its geometry's applies cost. The verdicts are the spike's two triggers
(docs/src/future-work/volumes/spikes.md#x25-a-volume-pools-geometry on the filesystem plan's
pages) and the rule for listings written in x25-predictions.md before the run, each traced to the
cells it rests on.
"""

import json
import os
import re
import statistics
import sys

# a cell's file name: its round, leg, geometry, kind and depth; a listing's; a fill's
LABEL = re.compile(r"^r(\d+)-(evo|optane)-(1m4k|4m64k|4m4k)-(through|back|read)-d(\d+)\.json$")
LISTING = re.compile(r"^l(\d+)-(evo|optane)-(1m4k|4m64k|4m4k)-d(\d+)\.json$")
FILL = re.compile(r"^fill-(evo|optane)-(1m4k|4m64k|4m4k)\.json$")

# each leg's host and device, in the order the report gives them
LEGS = [("evo", "titan", "the 970 EVO"), ("optane", "europa", "the Optane 900P")]
HOST = {leg: host for leg, host, _ in LEGS}
GEOMETRIES = ["1m4k", "4m64k", "4m4k"]
# each geometry's stripe, its blocks of header (the header block and its entry blocks), and the
# bytes its entries take a block when held in memory
GEOMETRY = {
    "1m4k": {"stripe": 1 << 20, "header_blocks": 3, "entry_bytes": 24.0},
    "4m64k": {"stripe": 4 << 20, "header_blocks": 6, "entry_bytes": 264.0 / 16},
    "4m4k": {"stripe": 4 << 20, "header_blocks": 8, "entry_bytes": 24.0},
}
KINDS = [("through", "write-through"), ("back", "write-back, no flush")]
TIB = float(1 << 40)
BLOCK = 4096
# the 10% a geometry may cost a write, and the tenth of a TiB's copy a listing may take
WRITE_BUDGET = 10.0
LISTING_SHARE = 0.10


def load(path):
    """A JSON file, or None when it is missing or unreadable"""
    try:
        with open(path) as file:
            return json.load(file)
    except (OSError, ValueError):
        return None


def data_device(facts, leg):
    """What the data device under a leg's holders read and wrote over a cell, or None"""
    if not facts:
        return None
    return ((facts.get("hosts") or {}).get(HOST[leg]) or {}).get("data")


def cell(report, facts, leg):
    """One cell's figures and marks, from the writer's report and the cell's facts"""
    # what would keep the cell out of every figure, and whether its applies held its writes
    marks = []
    if report["failures"]:
        marks.append("failures %d" % report["failures"])
    if any(holder["misses"] for holder in report["holders"]):
        marks.append("misses")
    read = report.get("read_back") or {}
    if read.get("mismatches"):
        marks.append("mismatches %d" % read["mismatches"])
    holder = report["holders"][0]
    waits = sum(each["ring_waits"] for each in report["holders"])
    device = data_device(facts, leg)
    figures = {
        "p50": report["latency"]["p50"],
        "p99": report["latency"]["p99"],
        "p999": report["latency"]["p999"],
        "iops": report["iops"],
        "waits": waits,
        "marks": marks,
        "own_written": None,
        "own_read": holder.get("device_read_bytes_per_byte"),
        "device_written": None,
        "device_read": None,
    }
    if report["op"] == "write":
        # the holder's journal and chunk bytes and its apply's unit reads, a byte written, and what
        # the data device wrote; its reads include the read back, so they are not quoted here
        figures["own_written"] = holder["device_bytes_per_byte"]
        if device and holder["bytes_written"]:
            figures["device_written"] = device["written_bytes"] / holder["bytes_written"]
    else:
        # the holder's unit reads a byte read, and what the data device read
        if device and holder["bytes_read"]:
            figures["device_read"] = device["read_bytes"] / holder["bytes_read"]
    return figures


def gather(directory):
    """Every cell, listing and fill under a directory"""
    cells, listings, fills = {}, {}, {}
    for name in sorted(os.listdir(directory)):
        path = os.path.join(directory, name)
        facts = load(path[: -len(".json")] + ".facts.json") if name.endswith(".json") else None
        match = LABEL.match(name)
        if match:
            round_, leg, geometry, kind, depth = match.groups()
            report = load(path)
            if report is not None:
                cells.setdefault((leg, geometry, kind, int(depth)), {})[int(round_)] = cell(report, facts, leg)
            continue
        match = LISTING.match(name)
        if match:
            round_, leg, geometry, depth = match.groups()
            report = load(path)
            if report is not None:
                listings.setdefault((leg, geometry, int(depth)), {})[int(round_)] = report
            continue
        match = FILL.match(name)
        if match:
            leg, geometry = match.groups()
            wall = None
            try:
                with open(path[: -len(".json")] + ".wall") as file:
                    start, end, mib = file.read().split()
                    wall = (float(end) - float(start), int(mib) << 20)
            except (OSError, ValueError):
                pass
            fills[(leg, geometry)] = {"report": load(path), "wall": wall, "facts": facts}
    return cells, listings, fills


def spread(rounds, key, counted=None):
    """The median, lowest and highest of a figure over the rounds no mark set apart, or None"""
    values = []
    for figures in rounds.values():
        if counted is None and figures.get("marks"):
            continue
        value = counted(figures) if counted else figures.get(key)
        if value is not None:
            values.append(value)
    if not values:
        return None
    return (statistics.median(values), min(values), max(values), len(values))


def fmt(value):
    """A figure with as many significant digits as a table needs"""
    size = abs(value)
    if size == 0:
        return "0"
    if size >= 1000:
        return "%.0f" % value
    if size >= 100:
        return "%.1f" % value
    if size >= 1:
        return "%.2f" % value
    return "%.3f" % value


def show(figure):
    """A median with its range, or a dash"""
    if figure is None:
        return "-"
    return "%s [%s–%s]" % (fmt(figure[0]), fmt(figure[1]), fmt(figure[2]))


def gib(value):
    """Bytes as GiB"""
    return "%s GiB" % fmt(value / (1 << 30))


def cost(figure, base, better):
    """What a geometry's figure costs against the base's, as a percentage, and what the rounds'
    ranges say of it: `costlier` or `cheaper` where they are disjoint, `overlap` where they are
    not; lower or higher is better"""
    if figure is None or base is None or base[0] == 0:
        return None
    if better == "lower":
        percent = (figure[0] / base[0] - 1) * 100
        worse, better_ = figure[1] > base[2], figure[2] < base[1]
    else:
        percent = (1 - figure[0] / base[0]) * 100
        worse, better_ = figure[2] < base[1], figure[1] > base[2]
    return (percent, "costlier" if worse else ("cheaper" if better_ else "overlap"))


def show_cost(result):
    """A cost and what the ranges say of it"""
    if result is None:
        return "-"
    percent, state = result
    said = {"costlier": "costlier, ranges disjoint", "cheaper": "cheaper, ranges disjoint", "overlap": "ranges overlap"}
    return "%+.1f%% (%s)" % (percent, said[state])


def rounds_of(rounds):
    """How many rounds count, of those run"""
    counted = sum(1 for figures in rounds.values() if not figures["marks"])
    return "%d of %d" % (counted, len(rounds))


def write_tables(cells, leg, out):
    """Every write cell of a leg: latency, rate, bytes a byte, and whether its applies held it"""
    for kind, name in KINDS:
        out.append("### Writes: %s, 4 KiB" % name)
        out.append("")
        out.append("| Geometry | Depth | p50 µs | p99 µs | p99.9 µs | writes a second | written a byte, the holder's | written a byte, the data device | read at apply a byte | apply-bound rounds | rounds |")
        out.append("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |")
        for depth in (1, 32):
            for geometry in GEOMETRIES:
                rounds = cells.get((leg, geometry, kind, depth))
                if not rounds:
                    continue
                bound = sum(1 for figures in rounds.values() if figures["waits"] and not figures["marks"])
                out.append("| %s | %d | %s | %s | %s | %s | %s | %s | %s | %d | %s |" % (
                    geometry, depth, show(spread(rounds, "p50")), show(spread(rounds, "p99")),
                    show(spread(rounds, "p999")), show(spread(rounds, "iops")),
                    show(spread(rounds, "own_written")), show(spread(rounds, "device_written")),
                    show(spread(rounds, "own_read")), bound, rounds_of(rounds)))
        out.append("")


def read_tables(cells, leg, out):
    """Every read cell of a leg: latency, rate and bytes read a byte"""
    out.append("### Reads: 4 KiB, uniformly random over the filled volume")
    out.append("")
    out.append("| Geometry | Depth | p50 µs | p99 µs | p99.9 µs | reads a second | read a byte, the holder's | read a byte, the data device | rounds |")
    out.append("| --- | --- | --- | --- | --- | --- | --- | --- | --- |")
    for depth in (1, 32):
        for geometry in GEOMETRIES:
            rounds = cells.get((leg, geometry, "read", depth))
            if not rounds:
                continue
            out.append("| %s | %d | %s | %s | %s | %s | %s | %s | %s |" % (
                geometry, depth, show(spread(rounds, "p50")), show(spread(rounds, "p99")),
                show(spread(rounds, "p999")), show(spread(rounds, "iops")), show(spread(rounds, "own_read")),
                show(spread(rounds, "device_read")), rounds_of(rounds)))
    out.append("")


def measure(depth):
    """What a cell at a depth is judged by: p50 at one in flight, the rate at 32"""
    return ("p50", "lower") if depth == 1 else ("iops", "higher")


def against(cells, leg, out):
    """Each 4 MiB geometry against 1m4k, cell by cell"""
    out.append("### Against 1m4k")
    out.append("")
    out.append("Depth 1 is judged by p50, depth 32 by the rate; a cost is the median's, above zero where the geometry is slower than 1m4k, and counts as a difference only where the rounds' ranges are disjoint.")
    out.append("")
    out.append("| Cell | Depth | 1m4k | 4m64k | 4m64k's cost | 4m4k | 4m4k's cost |")
    out.append("| --- | --- | --- | --- | --- | --- | --- |")
    for kind, name in KINDS + [("read", "read")]:
        for depth in (1, 32):
            key, better = measure(depth)
            base = spread(cells.get((leg, "1m4k", kind, depth)) or {}, key)
            wide = spread(cells.get((leg, "4m64k", kind, depth)) or {}, key)
            many = spread(cells.get((leg, "4m4k", kind, depth)) or {}, key)
            out.append("| %s | %d | %s | %s | %s | %s | %s |" % (
                name, depth, show(base), show(wide), show_cost(cost(wide, base, better)),
                show(many), show_cost(cost(many, base, better))))
    out.append("")


def listing_figures(rounds, key):
    """A listing's figure over its rounds, those that refused a chunk left out"""
    values = [report[key] for report in rounds.values() if not report.get("refused")]
    if not values:
        return None
    return (statistics.median(values), min(values), max(values), len(values))


def fill_rate(fills, leg, geometry):
    """A fill's bytes a second, from its first write to its last apply, or None"""
    fill = fills.get((leg, geometry))
    if not fill or not fill["wall"] or fill["wall"][0] <= 0:
        return None
    return fill["wall"][1] / fill["wall"][0]


def listing_tables(listings, fills, leg, out):
    """Each geometry's cold listing at both depths, and the fills the rule judges them against"""
    out.append("### Listings, cold")
    out.append("")
    out.append("| Geometry | Depth | µs a stripe | s a TiB | bytes read a stripe | stripes | rounds |")
    out.append("| --- | --- | --- | --- | --- | --- | --- |")
    for depth in (1, 32):
        for geometry in GEOMETRIES:
            rounds = listings.get((leg, geometry, depth))
            if not rounds:
                continue
            any_report = next(iter(rounds.values()))
            per = any_report["bytes_read"] / any_report["stripes"] if any_report["stripes"] else 0
            counted = sum(1 for report in rounds.values() if not report.get("refused"))
            out.append("| %s | %d | %s | %s | %s | %d | %d of %d |" % (
                geometry, depth, show(listing_figures(rounds, "us_a_stripe")),
                show(listing_figures(rounds, "secs_a_tib")), fmt(per), any_report["stripes"], counted, len(rounds)))
    out.append("")
    out.append("**The fills**, each volume written whole in order before the rounds, timed from the first write to the last apply:")
    out.append("")
    out.append("| Geometry | fill MB/s | a TiB copied at it, s | a tenth of that, s | the data device's bytes written a byte |")
    out.append("| --- | --- | --- | --- | --- |")
    for geometry in GEOMETRIES:
        rate = fill_rate(fills, leg, geometry)
        if rate is None:
            continue
        fill = fills[(leg, geometry)]
        device = data_device(fill["facts"], leg)
        written = device["written_bytes"] / fill["wall"][1] if device else None
        copy = TIB / rate
        out.append("| %s | %s | %s | %s | %s |" % (
            geometry, fmt(rate / 1e6), fmt(copy), fmt(copy * LISTING_SHARE), fmt(written) if written else "-"))
    out.append("")


def header_table(listings, out):
    """What each geometry's headers take a TiB: from the formats, and as the filesystem allocated"""
    out.append("## Headers a TiB")
    out.append("")
    out.append("Files and header bytes are the formats'; allocated is the filesystem's own count (st_blocks) over the chunks a listing found, set beside a chunk's length.")
    out.append("")
    out.append("| Geometry | files a TiB | header bytes a TiB | beside the data | entries if held in memory | a chunk's length | allocated a chunk, evo | allocated a chunk, optane |")
    out.append("| --- | --- | --- | --- | --- | --- | --- | --- |")
    for geometry in GEOMETRIES:
        shape = GEOMETRY[geometry]
        files = TIB / shape["stripe"]
        header = shape["header_blocks"] * BLOCK
        entries = TIB / BLOCK * shape["entry_bytes"]
        allocated = []
        length = None
        for leg, _, _ in LEGS:
            found = [report for (each, kind, _), rounds in listings.items() if each == leg and kind == geometry for report in rounds.values()]
            if found:
                length = found[0]["chunk_len"]
                allocated.append(fmt(statistics.median(report["allocated_a_chunk"] for report in found)))
            else:
                allocated.append("-")
        out.append("| %s | %s | %s | %.2f%% | %s | %s | %s | %s |" % (
            geometry, fmt(files), gib(files * header), header * 100.0 / shape["stripe"], gib(entries),
            fmt(length) if length else "-", allocated[0], allocated[1]))
    out.append("")


def verdicts(cells, listings, fills, out):
    """The two triggers and the listing rule, each traced to its cells"""
    out.append("## Verdicts")
    out.append("")
    # writes: write-through, the default durability, at both depths on both devices
    writes_met = True
    lines = []
    for leg, _, device in LEGS:
        for depth in (1, 32):
            key, better = measure(depth)
            base = spread(cells.get((leg, "1m4k", "through", depth)) or {}, key)
            wide = spread(cells.get((leg, "4m64k", "through", depth)) or {}, key)
            result = cost(wide, base, better)
            if result is None:
                writes_met = False
                lines.append("%s, depth %d: no figure" % (device, depth))
                continue
            if result[0] > WRITE_BUDGET:
                writes_met = False
            lines.append("%s, depth %d: %s" % (device, depth, show_cost(result)))
    out.append("1. **Does 4m64k cost a 4 KiB write no more than 10%?** Judged on write-through, the default, against 1m4k: " + "; ".join(lines) + ". %s" % (
        "**Yes, within 10% everywhere.**" if writes_met else "**No: past 10% somewhere, or unmeasured.**"))
    # reads: nothing means no difference the rounds can tell
    reads_met = True
    lines = []
    for leg, _, device in LEGS:
        for depth in (1, 32):
            key, better = measure(depth)
            base = spread(cells.get((leg, "1m4k", "read", depth)) or {}, key)
            wide = spread(cells.get((leg, "4m64k", "read", depth)) or {}, key)
            result = cost(wide, base, better)
            if result is None or result[1] == "costlier":
                reads_met = False
            lines.append("%s, depth %d: %s" % (device, depth, show_cost(result)))
    out.append("2. **Does 4m64k cost a 4 KiB read nothing?** Nothing is no difference the rounds' ranges can tell: " + "; ".join(lines) + ". %s" % (
        "**Yes.**" if reads_met else "**No.**"))
    out.append("3. **The first trigger**, 64 KiB units with a label a block costing a write no more than 10%% and a read nothing, is **%s**." % (
        "met: an attached pool keeps buckets' default geometry" if writes_met and reads_met else "not met: 1 MiB stripes of 4 KiB units stay preferred"))
    # listings: 1m4k's TiB at depth 32 against a tenth of a TiB's copy at its own fill rate
    listing_met = False
    lines = []
    for leg, _, device in LEGS:
        rate = fill_rate(fills, leg, "1m4k")
        small = listing_figures(listings.get((leg, "1m4k", 32)) or {}, "secs_a_tib")
        if rate is None or small is None:
            lines.append("%s: no figure" % device)
            continue
        budget = TIB / rate * LISTING_SHARE
        large = [listing_figures(listings.get((leg, geometry, 32)) or {}, "secs_a_tib") for geometry in ("4m64k", "4m4k")]
        under = all(figure is not None and figure[0] <= budget for figure in large)
        if small[0] > budget and under:
            listing_met = True
        lines.append("%s: 1m4k lists a TiB in %s s at depth 32, against a budget of %s s (a tenth of a TiB copied at its fill's %s MB/s); 4m64k %s s, 4m4k %s s" % (
            device, show(small), fmt(budget), fmt(rate / 1e6), show(large[0]), show(large[1])))
    out.append("4. **Are 1 MiB stripes' listings too slow?** By the rule written before the run: " + "; ".join(lines) + ". %s" % (
        "**Met: 4 MiB stripes with a larger header.**" if listing_met else "**Not met: 1 MiB stripes' listings are not what bounds a rebuild or a light scrub.**"))
    out.append("")


# each prediction as the leg, what it names, how to read it from the figures, and its range
def predicted(cells, listings, fills):
    """Every prediction with a range, beside what was measured"""
    def median(leg, geometry, kind, depth, key):
        figure = spread(cells.get((leg, geometry, kind, depth)) or {}, key)
        return figure[0] if figure else None

    def costed(leg, kind, depth):
        key, better = measure(depth)
        result = cost(spread(cells.get((leg, "4m64k", kind, depth)) or {}, key),
                      spread(cells.get((leg, "1m4k", kind, depth)) or {}, key), better)
        return result[0] if result else None

    def listed(leg, geometry, depth, key):
        figure = listing_figures(listings.get((leg, geometry, depth)) or {}, key)
        return figure[0] if figure else None

    rows = []
    for geometry in GEOMETRIES:
        rows.append(("evo: write-through p50 µs at depth 1, %s" % geometry, median("evo", geometry, "through", 1, "p50"), 1800, 2100))
        rows.append(("optane: write-through p50 µs at depth 1, %s" % geometry, median("optane", geometry, "through", 1, "p50"), 70, 100))
    for geometry in ("1m4k", "4m4k"):
        rows.append(("evo: write-through a second at depth 32, %s" % geometry, median("evo", geometry, "through", 32, "iops"), 4500, 8000))
        rows.append(("optane: write-through a second at depth 32, %s" % geometry, median("optane", geometry, "through", 32, "iops"), 25000, 45000))
    rows.append(("evo: 4m64k's write-through cost at depth 32, %", costed("evo", "through", 32), 5, 20))
    rows.append(("optane: 4m64k's write-through cost at depth 32, %", costed("optane", "through", 32), -10, 10))
    rows.append(("optane: write-back p50 µs at depth 1, 1m4k", median("optane", "1m4k", "back", 1, "p50"), 40, 90))
    rows.append(("evo: write-back p50 µs at depth 1, 1m4k", median("evo", "1m4k", "back", 1, "p50"), 60, 150))
    rows.append(("evo: 4m64k's write-back cost at depth 32, %", costed("evo", "back", 32), 10, 40))
    rows.append(("optane: 4m64k's write-back cost at depth 32, %", costed("optane", "back", 32), -10, 10))
    for leg in ("evo", "optane"):
        rows.append(("%s: written a byte at depth 1, 1m4k" % leg, median(leg, "1m4k", "through", 1, "own_written"), 3.95, 4.05))
        rows.append(("%s: written a byte at depth 32, 1m4k" % leg, median(leg, "1m4k", "through", 32, "own_written"), 3.8, 4.0))
        rows.append(("%s: read at apply a byte written, 4m64k" % leg, median(leg, "4m64k", "through", 32, "own_read"), 15, 16))
    rows.append(("optane: read p50 µs at depth 1, 1m4k", median("optane", "1m4k", "read", 1, "p50"), 45, 80))
    rows.append(("evo: read p50 µs at depth 1, 1m4k", median("evo", "1m4k", "read", 1, "p50"), 100, 200))
    rows.append(("optane: 4m64k's read cost at depth 1, %", costed("optane", "read", 1), 25, 50))
    rows.append(("evo: 4m64k's read cost at depth 1, %", costed("evo", "read", 1), 40, 100))
    for leg in ("evo", "optane"):
        rows.append(("%s: reads a second at depth 32, 1m4k" % leg, median(leg, "1m4k", "read", 32, "iops"), 30000, 70000))
        rows.append(("%s: 4m64k's read cost at depth 32, %%" % leg, costed(leg, "read", 32), 10, 40))
        rows.append(("%s: read a byte read, 4m64k" % leg, median(leg, "4m64k", "read", 1, "own_read"), 15.5, 16.5))
    for leg, low1, high1, low32, high32 in (("optane", 25, 40, 5, 10), ("evo", 90, 140, 10, 25)):
        rows.append(("%s: listing µs a stripe at depth 1, 1m4k" % leg, listed(leg, "1m4k", 1, "us_a_stripe"), low1, high1))
        rows.append(("%s: listing µs a stripe at depth 32, 1m4k" % leg, listed(leg, "1m4k", 32, "us_a_stripe"), low32, high32))
    for leg, ranges in (("optane", ((26, 42), (7, 11), (5, 10), (1.5, 3))), ("evo", ((95, 150), (25, 40), (10, 26), (3, 7)))):
        rows.append(("%s: listing s a TiB at depth 1, 1m4k" % leg, listed(leg, "1m4k", 1, "secs_a_tib"), *ranges[0]))
        rows.append(("%s: listing s a TiB at depth 1, 4m64k" % leg, listed(leg, "4m64k", 1, "secs_a_tib"), *ranges[1]))
        rows.append(("%s: listing s a TiB at depth 32, 1m4k" % leg, listed(leg, "1m4k", 32, "secs_a_tib"), *ranges[2]))
        rows.append(("%s: listing s a TiB at depth 32, 4m64k" % leg, listed(leg, "4m64k", 32, "secs_a_tib"), *ranges[3]))
    rate = fill_rate(fills, "evo", "1m4k")
    rows.append(("evo: the 1m4k fill, GB/s", rate / 1e9 if rate else None, 0.5, 1.2))
    return rows


def predictions(cells, listings, fills, out):
    """Each prediction's range beside the median measured"""
    out.append("## Predictions against what was measured")
    out.append("")
    out.append("| Prediction | Predicted | Measured | |")
    out.append("| --- | --- | --- | --- |")
    for name, value, low, high in predicted(cells, listings, fills):
        if value is None:
            out.append("| %s | %s to %s | - | unmeasured |" % (name, fmt(low), fmt(high)))
            continue
        where = "inside" if low <= value <= high else ("under" if value < low else "over")
        out.append("| %s | %s to %s | %s | %s |" % (name, fmt(low), fmt(high), fmt(value), where))
    out.append("")


def set_apart(directory, out):
    """Every cell x25-cells.txt marked, failed, or found apply-bound"""
    out.append("## Cells set apart or marked")
    out.append("")
    try:
        with open(os.path.join(directory, "x25-cells.txt")) as file:
            lines = [line.strip() for line in file if line.strip() and not line.strip().endswith(" ok")]
    except OSError:
        lines = ["x25-cells.txt is missing"]
    if not lines:
        out.append("None: every cell took every write and read, read back as written, and waited on no ring.")
    else:
        out.append("A cell marked apply-bound counts in every figure; one that failed, missed or read back wrong counts in none.")
        out.append("")
        for line in lines:
            out.append("- %s" % line)
    out.append("")


def main():
    """The report for a directory of rounds"""
    if len(sys.argv) != 2:
        sys.exit("usage: x25-report.py <directory of x25-lab.sh's output>")
    directory = sys.argv[1]
    cells, listings, fills = gather(directory)
    out = ["# X25 report", ""]
    runs = sum(len(rounds) for rounds in cells.values())
    lists = sum(len(rounds) for rounds in listings.values())
    out.append("%d timed cells and %d listings; every figure is the median of the rounds with the lowest and the highest in brackets. One holder a geometry on each device, over loopback under mutual kTLS, each filled whole before the rounds. Hosts, devices and builds are in x25-facts.txt; the predictions, written first, are x25-predictions.md." % (runs, lists))
    out.append("")
    for leg, host, device in LEGS:
        if not any(key[0] == leg for key in cells) and not any(key[0] == leg for key in listings):
            continue
        out.append("## %s: %s on %s" % (leg, device, host))
        out.append("")
        write_tables(cells, leg, out)
        read_tables(cells, leg, out)
        against(cells, leg, out)
        listing_tables(listings, fills, leg, out)
    header_table(listings, out)
    verdicts(cells, listings, fills, out)
    predictions(cells, listings, fills, out)
    set_apart(directory, out)
    print("\n".join(out))


if __name__ == "__main__":
    main()
