"""X39: a scan's next page asked ahead of its page's rows, priced.

The pre-check reads the captures `r<n>-res-s<k>.json` and `r<n>-arc-s<k>.json` that `STREAMS_ONLY=1`
of m24-exit-lab.sh writes, and prints, for each kind of scan and count of streams, the scan's time
over the rounds (median and range), its rows a second, its pages and those asked again, and whether
the two counts' ranges are disjoint. The A/B (`ab`) reads `AHEAD_ONLY=1`'s: the same scans with the
ahead off and on (`-off`, `-on`), and the cell beside a resident scan (`r<n>-cell-s<k>-<side>.json`),
its read and insert p99 over the scan's window. Run it with `python3 -I`.

    python3 -I shoal-spike-scan/results/x39-report.py target/lab/x39/captures
    python3 -I shoal-spike-scan/results/x39-report.py ab target/lab/x39-ab/captures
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


def main():
    """Print the pre-check's table and whether each kind's counts are disjoint, or the A/B's."""
    if len(sys.argv) == 3 and sys.argv[1] == "ab":
        ab(sys.argv[2])
        return
    if len(sys.argv) != 2:
        sys.exit("usage: x39-report.py [ab] <captures>")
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
