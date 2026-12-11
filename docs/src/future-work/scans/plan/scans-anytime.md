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
