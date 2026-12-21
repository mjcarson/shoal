---
id: "scans-anytime"
title: "Optional, any time"
group: "scans-plan"
docs: ["../prerequisites.md#optional"]
nodes:
  - id: "ycsb-e"
    title: "YCSB workload E in shoal-bench"
    optional: true
    docs: ["../prerequisites.md#optional", "../../../appendix/todos.md#what-f17-left-undone"]
    description:
      why: "shoal-bench has no YCSB workload E, short range scans, so Shoal has no figure to set beside published YCSB results."
      what: "Once built, shoal-bench runs YCSB's short range scans over a sorted table whose partitions hold many rows, a comparison with published YCSB figures."
  - id: "per-device-scan-figures"
    title: "A node's scan figures a device at a time"
    optional: true
    docs: ["../prerequisites.md#optional", "../../../appendix/todos.md#a-nodes-scan-figures-a-device-at-a-time"]
    description:
      why: "A node's scan figures carry only its dearest device's learned cost (`ScanFigures::cost_ps`), so on a mixed layout the SSD's cost, which item 467 found learned forty times too high, was in no record."
      what: "Each device's pace is in a node's figures by its number or root, with its learned cost, scans' busy time, waits and the reads taken for wakes."
    acceptance:
      - feature: "A node with its index and maps on one device and its archives on another reports each device's learned cost, busy time, waits and wake reads apart"
---
# Optional, any time

Optional work that feeds nothing, any time.
  - id: "O241"
    title: "O241 A read of entries takes two fifths more index steps since its chunks are a quarter of a step"
    optional: true
    docs: ["../../../appendix/optimizations.md#o241-a-read-of-entries-takes-two-fifths-more-index-steps-since-its-chunks-are-a-quarter-of-a-step"]
    description:
      why: "Since I487 a chunk is a quarter of a step and ends its step, so a read of 50,000 entries at one map takes 477 steps where it took 331, and 5 to 10% more of its own cpu."
      what: "A read of entries takes about as many steps as before I487's quartered chunks, with no chunk's serialize past 100 µs."
      details: "Filed 2026-12-21 by I487's in-process A/B (four rounds ABBA, `4ecc9346` against `8919b4d0`): a key at one map costs 3 to 8% more on europa and in titan's first reads after a restart, the sides' ranges apart. Each step pays the step clock's reads and a chunk's place whatever it holds."
    acceptance:
      - perf: "In process, a read of entries at one map takes no more index steps and no more of its own cpu than at `4ecc9346`, on titan and europa, four rounds ABBA (i487-ns-a-key-one-map-titan)"
