"""Item 432's loop, read: every start's initialization, and what its slow ones met.

    python3 -I shoal-spike-scan/results/i432/report.py ../shoal-benchmarks/shoal-spike-scan/results/i432/<label> [slow_ms]

For each round: how many starts, the slowest, how many took past slow_ms (2000 by default) or were
refused. For each slow or refused start: its tries and how each ended, and for every node the terms
it went through inside the start's window, how often it stood, its votes answered late and saved
late, and its slowest vote answer on either end.
"""

import json
import pathlib
import statistics
import sys


def window(transitions, start_ms, end_ms):
    """The transitions inside a start's window, with the one in force when it began."""
    before = [t for t in transitions if t["at_ms"] < start_ms]
    inside = [t for t in transitions if start_ms <= t["at_ms"] <= end_ms]
    return (before[-1:] if before else []) + inside


def node_line(node, start_ms, end_ms):
    """One node's story over a start's window, on one line."""
    view = node.get("metrics")
    if not view:
        return f"  node {node['index']}: no metrics ({node.get('error')})"
    kept = window(view["transitions"], start_ms, end_ms)
    terms = sorted({t["term"] for t in kept})
    stood = sum(1 for t in kept if t["state"] == "candidate")
    led = sorted({(t["leader"] or "none")[:8] for t in kept})
    answered = view["answered"]
    asked = view["asked"]
    def times(table, kind):
        entry = table.get(kind)
        if not entry:
            return "-"
        return f"{entry['count']}/{entry['late']} late/{entry['slowest_us'] // 1000}ms"
    now = view.get("now") or {}
    return (
        f"  node {node['index']} core {node['control_core']} shared {node['shared']}: "
        f"now {now.get('state')} t{now.get('term')} leader {(now.get('leader') or 'none')[:8]} "
        f"log {now.get('last_log_index')} commit {now.get('committed')}/{now.get('cluster_committed')}; "
        f"window terms {terms} stood {stood} leaders {led}; "
        f"answered vote {times(answered, 'vote')} pre_vote {times(answered, 'pre_vote')} "
        f"append {times(answered, 'append_entries')}; asked vote {times(asked, 'vote')} "
        f"pre_vote {times(asked, 'pre_vote')} append {times(asked, 'append_entries')}; "
        f"vote saves {view['vote_saves']['count']}/{view['vote_saves']['late']} late/"
        f"{view['vote_saves']['slowest_us'] // 1000}ms"
    )


def main():
    out = pathlib.Path(sys.argv[1])
    slow_ms = int(sys.argv[2]) if len(sys.argv) > 2 else 2000
    every = []
    for path in sorted((out / "starts").glob("r*.jsonl")):
        starts = [json.loads(line) for line in path.read_text().splitlines() if line.strip()]
        every.extend((path.stem, start) for start in starts)
        elapsed = [start["elapsed_ms"] for start in starts]
        slow = sum(1 for ms in elapsed if ms >= slow_ms)
        refused = sum(1 for start in starts if not start["applied"])
        print(
            f"{path.stem}: {len(starts)} starts, median {statistics.median(elapsed) if elapsed else 0:.0f} ms, "
            f"slowest {max(elapsed, default=0)} ms, {slow} past {slow_ms} ms, {refused} refused"
        )
    elapsed = sorted(start["elapsed_ms"] for _, start in every)
    if elapsed:
        def pct(p):
            return elapsed[min(len(elapsed) - 1, int(p * len(elapsed)))]
        print(
            f"all: {len(elapsed)} starts, median {pct(0.5)} ms, p90 {pct(0.9)} ms, p99 {pct(0.99)} ms, "
            f"slowest {elapsed[-1]} ms"
        )
    for round_name, start in every:
        if start["elapsed_ms"] < slow_ms and start["applied"]:
            continue
        end_ms = start["at_ms"] + start["elapsed_ms"]
        print(f"\n{round_name} {start['test']}: {start['elapsed_ms']} ms, applied {start['applied']}")
        print(f"  tries: {start['tries'] or start['error']}")
        for node in start.get("metrics") or []:
            print(node_line(node, start["at_ms"], end_ms))


if __name__ == "__main__":
    main()
