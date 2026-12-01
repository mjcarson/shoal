"""X39: a scan's next page asked ahead of its page's rows, priced.

The pre-check reads the captures `r<n>-res-s<k>.json` and `r<n>-arc-s<k>.json` that `STREAMS_ONLY=1`
of m24-exit-lab.sh writes, and prints, for each kind of scan and count of streams, the scan's time
over the rounds (median and range), its rows a second, its pages and those asked again, and whether
the two counts' ranges are disjoint. The A/B (`ab`) reads `AHEAD_ONLY=1`'s: the same scans with the
ahead off and on (`-off`, `-on`), and the cell beside a resident scan (`r<n>-cell-s<k>-<side>.json`),
its read and insert p99 over the scan's window. `o182` reads O182's A/B, which `ONE_STREAM_ONLY=1`
writes: the pre-check's scans alone, the cell beside a resident scan at each count
(`r<n>-cell-s<k>.json`) and the cell alone (`r<n>-cell-alone.json`), and prints the verdict of the
rule written before its rounds. Run it with `python3 -I`.

    python3 -I shoal-spike-scan/results/x39-report.py target/lab/x39/captures
    python3 -I shoal-spike-scan/results/x39-report.py ab target/lab/x39-ab/captures
    python3 -I shoal-spike-scan/results/x39-report.py o182 target/lab/o182/captures
"""

import json
import os
import re
import statistics
import sys

# a capture's name: its round, its kind and its streams a shard
NAME = re.compile(r"^r(\d+)-(res|arc)-s(\d+)\.json$")
# what each kind is called in the table
KINDS = {"res": "Resident", "arc": "Archived"}


def load(folder):
    """Every pre-check capture in a folder, by kind and streams, each a list of its rounds' scans.

    Arguments:
        folder: the captures' folder
    """
    found = {}
    for name in sorted(os.listdir(folder)):
        match = NAME.match(name)
        if not match:
            continue
        rnd, kind, streams = int(match.group(1)), match.group(2), int(match.group(3))
        with open(os.path.join(folder, name)) as handle:
            capture = json.load(handle)
        scan = capture.get("scan") or {}
        # a scan that did not finish, or handed out other rows, is no figure of a scan's time
        if not scan.get("finished") or scan.get("rows") != scan.get("rows_expected"):
            print(f"!! {name}: the scan did not finish whole: {scan.get('error')}", file=sys.stderr)
            continue
        if scan.get("id_sum") != scan.get("id_sum_expected"):
            print(f"!! {name}: the scan's rows are not the table's", file=sys.stderr)
            continue
        found.setdefault((kind, streams), []).append((rnd, scan))
    return found


def span(values):
    """A median and its range, as the table prints them.

    Arguments:
        values: the rounds' values
    """
    return f"{statistics.median(values):.1f} [{min(values):.1f}, {max(values):.1f}]"


# an A/B capture's name: its round, its kind, its streams a shard and its side
AB_NAME = re.compile(r"^r(\d+)-(res|arc|cell)-s(\d+)-(on|off)\.json$")


def disjoint(left, right):
    """Whether two sets of rounds' values have disjoint ranges.

    Arguments:
        left: one side's values
        right: the other's
    """
    return max(left) < min(right) or max(right) < min(left)


def ab(folder):
    """Print the A/B's tables: each scan alone by streams and side, and the cell beside a scan.

    Arguments:
        folder: the captures' folder
    """
    scans, cells = {}, {}
    for name in sorted(os.listdir(folder)):
        match = AB_NAME.match(name)
        if not match:
            continue
        kind, streams, side = match.group(2), int(match.group(3)), match.group(4)
        with open(os.path.join(folder, name)) as handle:
            capture = json.load(handle)
        scan = capture.get("scan") or {}
        if not scan.get("finished") or scan.get("rows") != scan.get("rows_expected"):
            print(f"!! {name}: the scan did not finish whole: {scan.get('error')}", file=sys.stderr)
            continue
        if kind == "cell":
            during = capture["during"]
            cells.setdefault((streams, side), []).append(
                (
                    scan["millis"] / 1000,
                    during["read"]["p99_us"],
                    during["insert"]["p99_us"],
                    during["ops_per_sec"],
                    during["read_p99_second_median_us"],
                    during["insert_p99_second_median_us"],
                )
            )
        else:
            scans.setdefault((kind, streams, side), []).append(scan)
    print("| Scan | Streams a shard | Ahead | Rounds | Scan, s | MiB/s of bodies | Asked ahead | Given up | Asked again |")
    print("| --- | --- | --- | --- | --- | --- | --- | --- | --- |")
    for kind in KINDS:
        for streams in (1, 2):
            for side in ("off", "on"):
                rounds = scans.get((kind, streams, side), [])
                if not rounds:
                    continue
                secs = [scan["millis"] / 1000 for scan in rounds]
                mib = [scan["bytes"] / (1 << 20) / (scan["millis"] / 1000) for scan in rounds]
                ahead = statistics.median([scan.get("asked_ahead", 0) for scan in rounds])
                given = statistics.median([scan.get("ahead_given_up", 0) for scan in rounds])
                again = statistics.median([scan["asked_again"] for scan in rounds])
                print(
                    f"| {KINDS[kind]} | {streams} | {side} | {len(rounds)} | {span(secs)} | {span(mib)} | "
                    f"{ahead:,.0f} | {given:,.0f} | {again:,.0f} |"
                )
    print()
    # each comparison the rule names, by its ratio of medians and whether the ranges are disjoint
    def compare(label, one, two):
        """Print one side's time against another's, by the ratio of their medians.

        Arguments:
            label: what the comparison is
            one: the first side's scans
            two: the side it is set against
        """
        if not one or not two:
            return
        a = [scan["millis"] / 1000 for scan in one]
        b = [scan["millis"] / 1000 for scan in two]
        verdict = "disjoint" if disjoint(a, b) else "overlapping"
        print(f"- {label}: {statistics.median(a) / statistics.median(b):.3f} times the time, the ranges {verdict}")
    for kind in KINDS:
        compare(f"{KINDS[kind]}, two streams a shard, ahead against not", scans.get((kind, 2, "on")), scans.get((kind, 2, "off")))
        compare(f"{KINDS[kind]}, one stream a shard, ahead against not", scans.get((kind, 1, "on")), scans.get((kind, 1, "off")))
        compare(f"{KINDS[kind]}, one stream ahead against two without", scans.get((kind, 1, "on")), scans.get((kind, 2, "off")))
    print()
    print(
        "| The cell beside a resident scan | Rounds | Scan, s | Read p99, µs | Insert p99, µs | "
        "Read p99 second by second, µs | Insert p99 second by second, µs | Ops/s |"
    )
    print("| --- | --- | --- | --- | --- | --- | --- | --- |")
    for key, label in (((2, "off"), "Two streams, as today"), ((2, "on"), "Two streams, ahead"), ((1, "on"), "One stream, ahead")):
        rounds = cells.get(key, [])
        if not rounds:
            continue
        print(
            f"| {label} | {len(rounds)} | {span([r[0] for r in rounds])} | {span([r[1] for r in rounds])} | "
            f"{span([r[2] for r in rounds])} | {span([r[4] for r in rounds])} | {span([r[5] for r in rounds])} | "
            f"{span([r[3] for r in rounds])} |"
        )
    print()
    base = cells.get((2, "off"), [])
    for key, label in (((2, "on"), "two streams ahead"), ((1, "on"), "one stream ahead")):
        other = cells.get(key, [])
        if not base or not other:
            continue
        for index, what in (
            (1, "read p99 over the window"),
            (2, "insert p99 over the window"),
            (4, "read p99 second by second"),
            (5, "insert p99 second by second"),
        ):
            a, b = [r[index] for r in other], [r[index] for r in base]
            worse = statistics.median(a) > statistics.median(b) and disjoint(a, b)
            print(
                f"- The cell's {what} beside {label}: {statistics.median(a) / statistics.median(b):.3f} times today's, "
                f"{'worse by a disjoint range' if worse else 'no worse by a disjoint range'}"
            )


# O182's cell captures: the cell beside a resident scan at a count of streams, or the cell alone
CELL_NAME = re.compile(r"^r(\d+)-cell-(s(\d+)|alone)\.json$")


def cell_figures(capture):
    """The figures of a cell over its middle window, the scan's own when one ran beside it.

    Arguments:
        capture: the arm's capture
    """
    during = capture["during"]
    return {
        "read": during["read"]["p99_us"],
        "insert": during["insert"]["p99_us"],
        "read_seconds": during["read_p99_second_median_us"],
        "insert_seconds": during["insert_p99_second_median_us"],
        "ops": during["ops_per_sec"],
        "failed": during.get("failed", 0),
    }


def o182(folder):
    """Print O182's A/B: the scans alone and the cell beside a resident scan at one and two streams a
    shard, the cell alone, and the verdict of the rule written before the rounds
    (shoal-spike-scan/results/o182/predictions.md).

    Arguments:
        folder: the captures' folder
    """
    # the scans alone, as the pre-check names them
    found = load(folder)
    # the cells beside a scan, by its streams, and the cell alone under None
    cells = {}
    for name in sorted(os.listdir(folder)):
        match = CELL_NAME.match(name)
        if not match:
            continue
        streams = int(match.group(3)) if match.group(3) else None
        with open(os.path.join(folder, name)) as handle:
            capture = json.load(handle)
        figures = cell_figures(capture)
        # a cell beside a scan counts only where its scan handed out the whole table
        if streams is not None:
            scan = capture.get("scan") or {}
            if not scan.get("finished") or scan.get("rows") != scan.get("rows_expected"):
                print(f"!! {name}: the scan did not finish whole: {scan.get('error')}", file=sys.stderr)
                continue
            figures["scan_secs"] = scan["millis"] / 1000
            figures["streams"] = scan.get("streams", 0)
            figures["asked_again"] = scan.get("asked_again", 0)
        cells.setdefault(streams, []).append(figures)
    # the scans alone, a row a kind and count
    print("| Scan alone | Streams a shard | Rounds | Scan, s | Rows/s | MiB/s of bodies | Streams | Pages | Asked again |")
    print("| --- | --- | --- | --- | --- | --- | --- | --- | --- |")
    for kind in KINDS:
        for streams in (1, 2):
            rounds = found.get((kind, streams), [])
            if not rounds:
                continue
            secs = [scan["millis"] / 1000 for _, scan in rounds]
            rows = [scan["rows"] / (scan["millis"] / 1000) for _, scan in rounds]
            mib = [scan["bytes"] / (1 << 20) / (scan["millis"] / 1000) for _, scan in rounds]
            made = statistics.median([scan.get("streams", 0) for _, scan in rounds])
            pages = statistics.median([scan["pages"] for _, scan in rounds])
            again = statistics.median([scan["asked_again"] for _, scan in rounds])
            print(
                f"| {KINDS[kind]} | {streams} | {len(rounds)} | {span(secs)} | {statistics.median(rows):,.0f} | "
                f"{span(mib)} | {made:,.0f} | {pages:,.0f} | {again:,.0f} |"
            )
    print()
    # the cells, the control first
    print(
        "| The cell | Rounds | Scan, s | Streams | Read p99, µs | Insert p99, µs | "
        "Read p99 second by second, µs | Insert p99 second by second, µs | Ops/s | Failed |"
    )
    print("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |")
    for key, label in ((None, "Alone, the control"), (2, "Beside two streams a shard"), (1, "Beside one stream a shard")):
        rounds = cells.get(key, [])
        if not rounds:
            continue
        scan_secs = span([r["scan_secs"] for r in rounds]) if key is not None else "-"
        made = f"{statistics.median([r['streams'] for r in rounds]):,.0f}" if key is not None else "-"
        print(
            f"| {label} | {len(rounds)} | {scan_secs} | {made} | {span([r['read'] for r in rounds])} | "
            f"{span([r['insert'] for r in rounds])} | {span([r['read_seconds'] for r in rounds])} | "
            f"{span([r['insert_seconds'] for r in rounds])} | {span([r['ops'] for r in rounds])} | "
            f"{sum(r['failed'] for r in rounds)} |"
        )
    print()
    # the rule, clause by clause: one stream against two
    print("## The rule")
    print()
    held = True
    for kind in KINDS:
        one = [scan["millis"] / 1000 for _, scan in found.get((kind, 1), [])]
        two = [scan["millis"] / 1000 for _, scan in found.get((kind, 2), [])]
        if not one or not two:
            print(f"- {KINDS[kind]} scan alone: **not measured**")
            held = False
            continue
        ratio = statistics.median(one) / statistics.median(two)
        # it fails only slower by more than 1% and by a disjoint range both (amended before any round)
        apart = disjoint(one, two)
        within = ratio <= 1.01 or not apart
        held = held and within
        verdict = "disjoint" if apart else "overlapping"
        print(
            f"- {KINDS[kind]} scan alone: one stream a shard takes {ratio:.4f} times two's time by the medians, "
            f"the ranges {verdict}: **{'holds' if within else 'fails'}** (at most 1.01, or overlapping)"
        )
    one, two = cells.get(1, []), cells.get(2, [])
    for field, what in (
        ("read", "read p99 over the scan's window"),
        ("insert", "insert p99 over the scan's window"),
        ("read_seconds", "read p99 second by second"),
        ("insert_seconds", "insert p99 second by second"),
    ):
        if not one or not two:
            print(f"- The cell's {what}: **not measured**")
            held = False
            continue
        a, b = [r[field] for r in one], [r[field] for r in two]
        worse = statistics.median(a) > statistics.median(b) and disjoint(a, b)
        better = statistics.median(a) < statistics.median(b) and disjoint(a, b)
        held = held and not worse
        state = "higher by a disjoint range" if worse else "lower by a disjoint range" if better else "the ranges overlapping"
        print(
            f"- The cell's {what} beside one stream a shard: {statistics.median(a) / statistics.median(b):.3f} "
            f"times two's, {state}: **{'fails' if worse else 'holds'}**"
        )
    print()
    print(f"**By the rule O182 is {'taken' if held else 'not taken'}.**")
    print()
    # each round's two cells side by side, and which ran first, since a round runs both on one node
    print("## Round by round")
    print()
    print(
        "| Round | First | Read p99, one stream, µs | Two, µs | One/two | Second by second, one, µs | Two, µs | One/two | "
        "Insert p99, one, µs | Two, µs | Ops/s, one | Two | The cell alone's read p99, µs |"
    )
    print("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |")
    rnd = 1
    while True:
        names = [os.path.join(folder, f"r{rnd}-cell-{arm}.json") for arm in ("s1", "s2", "alone")]
        if not all(os.path.exists(name) for name in names[:2]):
            break
        arms = []
        for name in names:
            if os.path.exists(name):
                with open(name) as handle:
                    arms.append(json.load(handle))
            else:
                arms.append(None)
        one, two, alone = arms
        a, b = cell_figures(one), cell_figures(two)
        # the arm that started first, by the driver's own clock
        first = "one" if one["started_unix_ms"] < two["started_unix_ms"] else "two"
        alone_read = f"{cell_figures(alone)['read']:,}" if alone else "-"
        print(
            f"| {rnd} | {first} | {a['read']:,} | {b['read']:,} | {a['read'] / b['read']:.2f} | "
            f"{a['read_seconds']:,} | {b['read_seconds']:,} | {a['read_seconds'] / b['read_seconds']:.2f} | "
            f"{a['insert']:,} | {b['insert']:,} | {a['ops']:,.0f} | {b['ops']:,.0f} | {alone_read} |"
        )
        rnd += 1


def main():
    """Print the pre-check's table and whether each kind's counts are disjoint, or the A/B's, or O182's."""
    if len(sys.argv) == 3 and sys.argv[1] == "ab":
        ab(sys.argv[2])
        return
    if len(sys.argv) == 3 and sys.argv[1] == "o182":
        o182(sys.argv[2])
        return
    if len(sys.argv) != 2:
        sys.exit("usage: x39-report.py [ab|o182] <captures>")
    found = load(sys.argv[1])
    print("| Scan | Streams a shard | Rounds | Scan, s | Rows/s | MiB/s of bodies | Pages | Asked again |")
    print("| --- | --- | --- | --- | --- | --- | --- | --- |")
    for kind in KINDS:
        for streams in (1, 2):
            rounds = found.get((kind, streams), [])
            if not rounds:
                continue
            secs = [scan["millis"] / 1000 for _, scan in rounds]
            rows = [scan["rows"] / (scan["millis"] / 1000) for _, scan in rounds]
            mib = [scan["bytes"] / (1 << 20) / (scan["millis"] / 1000) for _, scan in rounds]
            pages = statistics.median([scan["pages"] for _, scan in rounds])
            again = statistics.median([scan["asked_again"] for _, scan in rounds])
            print(
                f"| {KINDS[kind]} | {streams} | {len(rounds)} | {span(secs)} | {statistics.median(rows):,.0f} | "
                f"{span(mib)} | {pages:,.0f} | {again:,.0f} |"
            )
    print()
    for kind in KINDS:
        one = [scan["millis"] / 1000 for _, scan in found.get((kind, 1), [])]
        two = [scan["millis"] / 1000 for _, scan in found.get((kind, 2), [])]
        if not one or not two:
            continue
        disjoint = max(one) < min(two) or max(two) < min(one)
        ratio = statistics.median(one) / statistics.median(two)
        verdict = "disjoint" if disjoint else "overlapping"
        print(f"- {KINDS[kind]}: one stream a shard takes {ratio:.3f} times two's time, the ranges {verdict}")


if __name__ == "__main__":
    main()
