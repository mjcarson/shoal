#!/usr/bin/env python3
"""Item 468's side-cluster table: each capture's ordered index steps by arm and member.

A capture's server series are its members' cumulative figures a second, so an arm's figures are its last sample less
its first. Each row is one arm of one capture on one member: its index steps, their mean on their own cpu, the keys a
step looked at, the cost a key on its own cpu, the steps past 100 us on their own cpu, and those steps' keys and cpu.
Arm 0 of `alone` and `fresh` reads entries, arm 1 whole rows; `entries` and `rows` captures' arm 1 is the cell beside
an ordered read.

    python3 -I steps.py <captures dir> [--summary]
"""

import json
import sys
from pathlib import Path

HOSTS = ("europa", "titan", "hyperion")


def indexes(sample, host):
    """A member's index step figures in one server sample

    Arguments:
        sample: the sample
        host: the member
    """
    return sample["scans"][host]["scan"]["indexes"]


def arms(path):
    """Every arm of a capture, its members' figures over the arm

    Arguments:
        path: the capture
    """
    capture = json.loads(Path(path).read_text())
    for at, arm in enumerate(capture["arms"]):
        for run in arm["runs"]:
            series = [s for s in run.get("server_series", []) if s.get("scans")]
            if len(series) < 2:
                continue
            for host in HOSTS:
                if host not in series[0]["scans"]:
                    continue
                first, last = indexes(series[0], host), indexes(series[-1], host)
                steps = last["all"]["steps"] - first["all"]["steps"]
                if steps <= 0:
                    continue
                cpu = last["all"]["cpu_ns"] - first["all"]["cpu_ns"]
                keys = last["all"]["keys"] - first["all"]["keys"]
                long_steps = last["long"]["steps"] - first["long"]["steps"]
                yield {
                    "arm": at,
                    "host": host,
                    "steps": steps,
                    "cpu_us": cpu / steps / 1000,
                    "keys": keys / steps,
                    "ns_key": cpu / max(keys, 1),
                    "past_cpu": last["past_cpu"][0] - first["past_cpu"][0],
                    "past_wall": last["past"][0] - first["past"][0],
                    "long_keys": (last["long"]["keys"] - first["long"]["keys"]) / max(long_steps, 1),
                    "long_cpu_us": (last["long"]["cpu_ns"] - first["long"]["cpu_ns"]) / max(long_steps, 1) / 1000,
                    "longest_cpu_us": last["longest"]["cpu_ns"] / 1000,
                }


def main():
    """Write every capture's arms, or with --summary the steps past 100 us on their cpu by host and capture"""
    folder = Path(sys.argv[1])
    summary = "--summary" in sys.argv[2:]
    rows = []
    for path in sorted(folder.glob("m27-r*-*.json")):
        if path.stem.endswith("-load"):
            continue
        for arm in arms(path):
            rows.append((path.stem, arm))
    if summary:
        print("| Capture | " + " | ".join(f"{h}: steps, past 100 us on cpu" for h in HOSTS) + " |")
        print("|" + " --- |" * (len(HOSTS) + 1))
        for stem in sorted({stem for stem, _ in rows}):
            cells = []
            for host in HOSTS:
                mine = [arm for s, arm in rows if s == stem and arm["host"] == host]
                cells.append(f"{sum(a['steps'] for a in mine):,}, {sum(a['past_cpu'] for a in mine):,}")
            print(f"| {stem} | " + " | ".join(cells) + " |")
        return
    print("| Capture | Arm | Host | Steps | Mean on cpu, us | Keys a step | ns a key | Past 100 us on cpu | by the wall | "
          "Their keys | Their cpu, us | Longest on cpu, us |")
    print("|" + " --- |" * 12)
    for stem, a in rows:
        print(f"| {stem} | {a['arm']} | {a['host']} | {a['steps']:,} | {a['cpu_us']:.1f} | {a['keys']:.1f} | "
              f"{a['ns_key']:.0f} | {a['past_cpu']:,} | {a['past_wall']:,} | {a['long_keys']:.1f} | "
              f"{a['long_cpu_us']:.1f} | {a['longest_cpu_us']:.0f} |")


if __name__ == "__main__":
    main()
