"""X39's pre-check: a scan alone at one and two streams a shard, resident and archived.

Reads the captures `r<n>-res-s<k>.json` and `r<n>-arc-s<k>.json` that `STREAMS_ONLY=1` of
m24-exit-lab.sh writes, and prints, for each kind of scan and count of streams, the scan's time over
the rounds (median and range), its rows a second, its pages and those asked again, and whether the
two counts' ranges are disjoint. Run it with `python3 -I`.

    python3 -I shoal-spike-scan/results/x39-report.py target/lab/x39/captures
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


def main():
    """Print the pre-check's table and whether each kind's counts are disjoint."""
    if len(sys.argv) != 2:
        sys.exit("usage: x39-report.py <captures>")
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
