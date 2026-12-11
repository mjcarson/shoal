#!/usr/bin/env python3
"""I467's report: X21's pages leg with every device's learned cost, by layout, arm and round.

Reads the records x21-lab.sh's fetch-host copied (pages-<layout>-<place>.jsonl) and prints markdown:

  python3 shoal-spike-scan/results/i467-report.py ../shoal-benchmarks/shoal-spike-scan/results/i467/<run>/x21/titan

- the covering arms archived, one in flight, by layout and round, with the SSD pace's cost before and after the arm,
  its busy time, its index reads' mean place and its takes' waits; and the ratio of the mixed layout's median to the
  SSD layout's (I467's criterion, at least 0.8);
- every stretch in order by layout and round (the start, the restart, the check, each arm) with each pace's cost at
  its end, so the stretch that taught a device its cost is read in order;
- each window that raised a pace's cost by half or more, with the reads by kind in it and its longest place.
"""

import json
import statistics
import sys
from pathlib import Path


def records(folder):
    """Every pages and pace record of every pages file in a folder, by its layout and place"""
    # one file a layout
    out = {}
    for path in sorted(Path(folder).glob("pages-*.jsonl")):
        layout = path.stem[len("pages-"):]
        rows = []
        for line in path.read_text().splitlines():
            line = line.strip()
            if line.startswith("{"):
                rows.append(json.loads(line))
        out[layout] = rows
    return out


def ns_byte(ps):
    """A cost in picoseconds a byte as nanoseconds a byte, to one place"""
    return f"{ps / 1000:.1f}" if ps else "none"


def stretch_name(row):
    """What a record is of: an arm with its state and pages in flight, or the pace record's stretch"""
    if row.get("leg") == "pace":
        return row["what"]
    return f"{row['state']} {row['arm']}:{row['in_flight']}"


def main():
    """Print the report"""
    folder = sys.argv[1]
    by_layout = records(folder)
    print(f"# I467's pages leg\n\nFrom `{folder}`.\n")
    # the criterion: archived covering pages one in flight, entries a second, by layout and round
    print("## Archived covering pages, one in flight\n")
    print("| Layout | Round | Entries/s | SSD cost before, ns/B | after | SSD pace busy ms | index reads | mean place µs | "
          "longest place µs | take waits ms |")
    print("| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |")
    medians = {}
    for layout, rows in by_layout.items():
        rates = []
        for row in rows:
            if row.get("leg") != "pages" or row.get("state") != "archived" or row.get("arm") != "covering":
                continue
            if row.get("in_flight") != 1:
                continue
            rates.append(row["rows_per_sec"])
            index = row.get("pace_ssd_kinds", {}).get("index", {})
            longest = max((w["longest_us"] for w in row.get("pace_ssd_learned", [])), default=0)
            print(f"| {layout} | {row['round']} | {row['rows_per_sec']:,.0f} | "
                  f"{ns_byte(row.get('pace_ssd_cost_start_ps', 0))} | {ns_byte(row.get('pace_ssd_cost_end_ps', 0))} | "
                  f"{row.get('pace_ssd_busy_ms', 0):,.0f} | {index.get('reads', 0):,} | {index.get('mean_us', 0):.0f} | "
                  f"{longest:,.0f} | {row.get('pace_ssd_take_wait_ms', 0):,.0f} |")
        if rates:
            medians[layout] = statistics.median(rates)
    print()
    if "day-ssd" in medians and "day-mixed" in medians:
        ratio = medians["day-mixed"] / medians["day-ssd"]
        print(f"**Day-major mixed over SSD, at the median: {medians['day-mixed']:,.0f} / {medians['day-ssd']:,.0f} = "
              f"{ratio:.3f}** (the criterion: at least 0.8).\n")
    # every stretch in order, each pace's cost at its end
    print("## Every stretch in order, each pace's cost at its end\n")
    for layout, rows in by_layout.items():
        print(f"### {layout}\n")
        print("| Round | Stretch | Rate | SSD cost, ns/B | Disk cost, ns/B | SSD windows learned | SSD reads by kind |")
        print("| ---: | --- | ---: | ---: | ---: | ---: | --- |")
        for row in rows:
            if row.get("leg") not in ("pages", "pace"):
                continue
            kinds = row.get("pace_ssd_kinds", {})
            by_kind = ", ".join(
                f"{name} {kind['reads']} ({kind['mean_us']:.0f} µs" + (f", {kind['woken']} woken)" if kind.get("woken") else ")")
                for name, kind in kinds.items()
            )
            rate = f"{row['rows_per_sec']:,.0f}" if "rows_per_sec" in row else ""
            print(f"| {row.get('round')} | {stretch_name(row)} | {rate} | {ns_byte(row.get('pace_ssd_cost_end_ps', 0))} | "
                  f"{ns_byte(row.get('pace_disk_cost_end_ps', 0))} | {len(row.get('pace_ssd_learned', []))} | {by_kind} |")
        print()
    # the windows that raised a device's cost by half or more, and what was in them
    print("## Windows that raised a cost by half or more\n")
    print("| Layout | Round | Stretch | Device | At ms | Before ns/B | Shown | After | Busy ms | Reads by kind | "
          "Longest place µs |")
    print("| --- | ---: | --- | --- | ---: | ---: | ---: | ---: | ---: | --- | ---: |")
    for layout, rows in by_layout.items():
        for row in rows:
            for device in ("ssd", "disk"):
                for window in row.get(f"pace_{device}_learned", []):
                    before = window["before_ps"]
                    if before and window["after_ps"] < before * 1.5:
                        continue
                    reads = ", ".join(f"{name} {count}" for name, count in window["reads"].items())
                    print(f"| {layout} | {row.get('round')} | {stretch_name(row)} | {device} | {window['at_ms']:,.0f} | "
                          f"{ns_byte(before)} | {ns_byte(window['shown_ps'])} | {ns_byte(window['after_ps'])} | "
                          f"{window['busy_ms']:,.1f} | {reads} | {window['longest_us']:,.0f} {window['longest']} |")


if __name__ == "__main__":
    main()
