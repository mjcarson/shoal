---
id: "x43steps"
title: "X43's lab branch and its legs"
group: "latency-levels"
docs: ["../spikes.md#x43-latency-levels-priced"]
nodes:
  - id: "x43-branch"
    title: "X43's lab branch"
    docs: ["../spikes.md#x43-latency-levels-priced"]
    description:
      why: "None of W43's mechanisms exists: no Critical task queue or level on a request, no device gate that counts a WAL's syncs, and no latency-ring routing or SQE priority in glommio, so none can be measured."
      what: "A lab branch, never merged: a Critical queue and level-marked gets, a device gate switched by environment that counts every Standard I/O, the fork's latency ring and ioprio by task queue, and standalone device and link programs."
    acceptance:
      - unit: "The device gate holds Bulk to its depth while a Standard I/O was in flight within its hold, and lets it read sixteen deep otherwise"
      - unit: "A read from a task queue marked for the latency ring is submitted there, and one from a queue given an ioprio carries it in its SQE"
      - feature: "Every leg's program runs every arm in a quick pass on its hosts"
  - id: "x43-cpu"
    title: "X43 leg 1: a Critical get beside Standard saturation and Bulk steps"
    needs: ["x43-branch"]
    docs: ["../latency-levels.md#glommios-rings-and-queues-read-for-this"]
    description:
      why: "Whether a Critical task queue and the latency ring keep a Critical get's p99 beside Standard gets at saturation and a Bulk scan's steps is unmeasured, and m40-latency-ring is built only if the ring buys 20 µs."
      what: "In process on europa: a Critical get's p99, max and queue time alone, beside Standard saturation, beside Bulk pages and beside both, its reads on the main ring and on the latency ring, against the same gets with no level."
    acceptance:
      - feature: "Predictions committed before the first run"
      - perf: "The latency ring's change to a Critical get's p99 beside Standard saturation and Bulk pages, four runs a side, recorded with its range (critical-get-p99-us)"
      - feature: "The record says whether m40-latency-ring is built, the ring buying 20 µs or more at the p99, or dropped"
  - id: "x43-device"
    title: "X43 leg 2: a device's gate by hold and depth"
    needs: ["x43-branch"]
    docs: ["../latency-levels.md#a-device"]
    description:
      why: "No hold and depth for a Bulk gate is known that keeps a Standard read stream's p99 within W7's budget beside a WAL's syncs on any kind of device, nor what the kernel's I/O priority buys a disk."
      what: "A standalone program prices the gate on europa's Optane and disk and the Zen1 hosts' 970 EVOs and disks: Standard p99 and Bulk rate by rate, hold and depth, and the disks and NVMe under mq-deadline with each level's ioprio."
    acceptance:
      - feature: "Predictions committed before the first run"
      - feature: "For each kind of device the record names the holds and depths that keep Standard's p99 within W7's budget of Standard alone beside Bulk, with Bulk's rate there, or says none does"
      - feature: "The disks' Standard p99 beside Bulk at ioprio idle under mq-deadline, against no priority, is recorded"
  - id: "x43-link"
    title: "X43 leg 3: a link's gate against F147's share and fq's bands"
    needs: ["x43-branch"]
    docs: ["../latency-levels.md#a-link"]
    description:
      why: "Whether a link's gate or sch_fq's priority bands hold a Standard connection's p99 beside a Bulk stream better than F147's fixed quarter is unmeasured, above all where two members answer one client."
      what: "A standalone program on the lab's gigabit links prices Bulk unpaced, F147's share, a link's gate at three holds and fq's bands by a Standard connection's p99, one member and then two answering one client."
    acceptance:
      - feature: "Predictions committed before the first run"
      - feature: "The record gives a Standard connection's p99 and the Bulk side's rate under each mode, one member and two, and says whether the gate holds where two members answer one client"
  - id: "x43-whole"
    title: "X43 leg 4: the reference cell beside a whole scan of Big at Bulk"
    needs: ["x43-device"]
    docs: ["../latency-levels.md#how-it-would-be-measured"]
    description:
      why: "Whether the gate keeps the reference cell within W7's budget beside a whole scan while Big alone reads at least three quarters of its unpaced rate is the design's central clause, and unmeasured on the engine."
      what: "M23's harness on the lab: the cell beside a whole scan of Big and Big alone, today's pace against the gate at leg 2's hold and depth against the pace lifted, in twelve side-rounds."
    acceptance:
      - feature: "Predictions committed before the first run"
      - perf: "The cell's read and insert p99 beside a whole scan of Big under the gate, against W7's budget of the cell alone (cell-read-p99-ms)"
      - perf: "Big alone under the gate reads at least three quarters of its partitions a second with the pace lifted (big-alone-partitions-s)"
---
# X43's lab branch and its legs

X43's work as planned on 2026-12-24, as the user decided it: the lab branch first, then the four legs. The device's
and the link's legs are standalone programs, so each grid cell takes seconds rather than a whole scan of `Big`; the
cpu's leg runs in process on europa; and the whole's leg runs on M23's harness at the hold and depth the device's leg
picks, which is its one arrow besides the branch.
