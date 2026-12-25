---
id: "x43steps"
title: "X43's lab branch and its legs"
group: "latency-levels"
docs: ["../spikes.md#x43-latency-levels-priced"]
nodes:
  - id: "x43-branch"
    title: "X43's lab branch"
    status: done
    docs: ["../spikes.md#x43-latency-levels-priced"]
    description:
      why: "None of W43's mechanisms exists: no Critical task queue or level on a request, no device gate that counts a WAL's syncs, and no latency-ring routing or SQE priority in glommio, so none can be measured."
      what: "A lab branch, never merged: a Critical queue and level-marked gets, a device gate switched by environment that counts every Standard I/O, the fork's latency ring and ioprio by task queue, and standalone device and link programs."
    acceptance:
      - unit: { text: "The device gate holds Bulk to its depth while a Standard I/O was in flight within its hold, and lets it read sixteen deep otherwise", test: "shoal-core/src/server/scans.rs::tests::x43_the_gate_holds_bulk_to_its_depth_while_standard_io_is_in_flight", status: "met" }
      - unit: { text: "A read from a task queue marked for the latency ring is submitted there, and one from a queue given an ioprio carries it in its SQE", test: "glommio/src/executor/mod.rs::test::x43_a_queue_marked_for_the_latency_ring_reads_there", status: "met" }
      - feature: { text: "Every leg's program runs every arm in a quick pass on its hosts", test: "docs/src/future-work/scans/latency-levels-priced.md", status: "met" }
  - id: "x43-cpu"
    status: done
    title: "X43 leg 1: a Critical get beside Standard saturation and Bulk steps"
    needs: ["x43-branch"]
    docs: ["../latency-levels.md#glommios-rings-and-queues-read-for-this"]
    description:
      why: "Whether a Critical task queue and the latency ring keep a Critical get's p99 beside Standard gets at saturation and a Bulk scan's steps is unmeasured, and m40-latency-ring is built only if the ring buys 20 µs."
      what: "In process on europa: a Critical get's p99, max and queue time alone, beside Standard saturation, beside Bulk pages and beside both, its reads on the main ring and on the latency ring, against the same gets with no level."
      details: "Run 2026-12-24 (`shoal-spike-scan/results/x43/cpu-report.md`). The latency ring took 318 µs [316, 321] off a Critical get's p99 beside Standard saturation and 208 [147, 216] beside saturation and Bulk pages both, disjoint; alone it made no difference (-2 µs [-8, +3]). The Critical inbox and queue alone took the p99 beside saturation to 0.84 of the control's, the latency ring to 0.60: the connection's reader and the relay were not Critical. Standard's rate stayed 0.990 to 0.997 of the control's. So m40-latency-ring is built."
    acceptance:
      - feature: { text: "Predictions committed before the first run", test: "shoal-spike-scan/results/x43/predictions.md", status: "met" }
      - perf: { text: "The latency ring takes at least 20 µs off a Critical get's p99 beside Standard saturation, against the main ring's 1,125 µs (critical-get-p99-us)", metric: "critical-get-p99-us", at-most: 1105 }
      - feature: { text: "The record says whether m40-latency-ring is built, the ring buying 20 µs or more at the p99, or dropped", test: "docs/src/future-work/scans/latency-levels-priced.md", status: "met" }
    performance:
      labels: ["Main ring", "Latency ring"]
      metrics:
        - { name: "A Critical get's p99 beside Standard gets at saturation, µs", key: "critical-get-p99-us", unit: "µs", better: lower, before: [1125, 1121, 1143], after: [806, 805, 822] }
        - { name: "A Critical get's p99 beside Standard saturation and Bulk pages both, µs", key: "critical-get-p99-both-us", unit: "µs", better: lower, before: [1364, 1264, 1377], after: [1160, 1048, 1220] }
        - { name: "A Critical get's p99 beside Bulk pages alone, µs", key: "critical-get-p99-bulk-us", unit: "µs", better: lower, before: [932, 874, 964], after: [882, 868, 889] }
        - { name: "A Critical get's p99 alone, µs", key: "critical-get-p99-alone-us", unit: "µs", better: lower, before: [219, 213, 227], after: [222, 214, 228] }
      note: "shoal/tests/levels.rs on X43's lab branch (42a9858f, glommio x43-spike 1c545d5), in process on europa: one shard on cpu 8 by utils::place_timing, storage on the Optane, release, governor performance, the tmdb node held. Critical gets at 200 a second, open loop, each a fresh key of 100,000 archived partitions read after a restart; Standard gets closed loop at saturation; Bulk a scan's client pages back to back. Four runs a side, each figure [median, lo, hi] over the runs (2026-12-24)."
  - id: "x43-device"
    status: done
    title: "X43 leg 2: a device's gate by hold and depth"
    needs: ["x43-branch"]
    docs: ["../latency-levels.md#a-device"]
    description:
      why: "No hold and depth for a Bulk gate is known that keeps a Standard read stream's p99 within W7's budget beside a WAL's syncs on any kind of device, nor what the kernel's I/O priority buys a disk."
      what: "A standalone program prices the gate on europa's Optane and disk and the Zen1 hosts' 970 EVOs and disks: Standard p99 and Bulk rate by rate, hold and depth, and the disks and NVMe under mq-deadline with each level's ioprio."
      details: "Run 2026-12-25, two rounds in opposite orders (`shoal-spike-scan/results/x43/device-report.md`). Bulk alone under the gate read its whole unpaced rate on every device. The Optane takes the gate at a 0.5 ms hold, every cell holding W7's budget. A 970 EVO takes it at holds of 5 ms or more, any depth, at 1.28 times today's pace beside 1,000 a second; a 970 EVO's WAL flushing back to back shut every hold. Disks keep today's pace: no cell held on hyperion's or europa's. Bulk at ioprio idle cut a disk's Standard p99 beside unpaced Bulk to 0.03 to 0.50 of best effort's without keeping the budget (O251). Found: O250, O251."
    acceptance:
      - feature: { text: "Predictions committed before the first run", test: "shoal-spike-scan/results/x43/predictions.md", status: "met" }
      - feature: { text: "For each kind of device the record names the holds and depths that keep Standard's p99 within W7's budget of Standard alone beside Bulk, with Bulk's rate there, or says none does", test: "shoal-spike-scan/results/x43/device-report.md", status: "met" }
      - feature: { text: "The disks' Standard p99 beside Bulk at ioprio idle under mq-deadline, against no priority, is recorded", test: "shoal-spike-scan/results/x43/device-report.md", status: "met" }
    performance:
      labels: ["Today's pace", "The gate"]
      metrics:
        - { name: "Bulk alone on europa's Optane, MiB a second", key: "device-bulk-alone-optane-mibs", unit: "MiB/s", better: higher, before: [104, 103, 104], after: [2218, 2213, 2222] }
        - { name: "Bulk alone on hyperion's 970 EVO, MiB a second", key: "device-bulk-alone-970evo-mibs", unit: "MiB/s", better: higher, before: [22.9, 22.6, 23.2], after: [803, 802, 804] }
        - { name: "Bulk beside Standard at 1,000 a second with no WAL on europa's Optane, the gate at 0.5 ms and depth 1, MiB a second", key: "device-n1000-optane-bulk-mibs", unit: "MiB/s", better: higher, before: [103, 103, 104], after: [1121, 1111, 1131] }
        - { name: "Standard's p99 there, µs; the budget 155", key: "device-n1000-optane-p99-us", unit: "µs", better: lower, before: [83.2, 82.9, 83.4], after: [140, 139, 140] }
        - { name: "Bulk beside Standard at 1,000 a second with no WAL on hyperion's 970 EVO, the gate at 5 ms and depth 16, MiB a second", key: "device-n1000-970evo-bulk-mibs", unit: "MiB/s", better: higher, before: [21.6, 21.5, 21.7], after: [27.6, 27.1, 28.1] }
        - { name: "Standard's p99 there, µs; the budget 271", key: "device-n1000-970evo-p99-us", unit: "µs", better: lower, before: [224, 224, 225], after: [231, 231, 232] }
      note: "x43-device on X43's lab branch (42a9858f), one glommio executor with O_DIRECT on a device's own XFS, its pace a copy of TablePace's: Standard 4 KiB reads at random offsets, open loop and Poisson spaced, beside Bulk reads walking a file of their own in M23's size mix. 15 s measured an arm after 3 s warm-up, two rounds in opposite orders, each figure [median, lo, hi] over the rounds; the hosts under performance with their tmdb nodes held (2026-12-25)."
  - id: "x43-link"
    status: done
    title: "X43 leg 3: a link's gate against F147's share and fq's bands"
    needs: ["x43-branch"]
    docs: ["../latency-levels.md#a-link"]
    description:
      why: "Whether a link's gate or sch_fq's priority bands hold a Standard connection's p99 beside a Bulk stream better than F147's fixed quarter is unmeasured, above all where two members answer one client."
      what: "A standalone program on the lab's gigabit links prices Bulk unpaced, F147's share, a link's gate at three holds and fq's bands by a Standard connection's p99, one member and then two answering one client."
      details: "Run 2026-12-25, four rounds a client (`shoal-spike-scan/results/x43/link-report.md`), from europa (2.5 GbE) and from hyperion (gigabit). With two members answering hyperion's gigabit port, every gate and fq left a Standard connection's p99 at 3.7 to 4.5 times the share's, retransmitting 413 to 1,840 segments a member an arm: the member whose Bulk filled the port beside the other answered no Standard request, so its gate never shut. So the link keeps F147's share. Under two shares europa sent 625 Mbit a second and titan 250, and Standard's p99 rose to 1.18 ms against one share's 0.611 (F147's first limitation, measured)."
    acceptance:
      - feature: { text: "Predictions committed before the first run", test: "shoal-spike-scan/results/x43/predictions.md", status: "met" }
      - feature: { text: "The record gives a Standard connection's p99 and the Bulk side's rate under each mode, one member and two, and says whether the gate holds where two members answer one client", test: "shoal-spike-scan/results/x43/link-report.md", status: "met" }
    performance:
      labels: ["F147's share", "A link's gate at 5 ms"]
      metrics:
        - { name: "A Standard connection's p99 with two members' Bulk answering hyperion's gigabit port, ms", key: "link-two-members-standard-p99-ms", unit: "ms", better: lower, before: [1.18, 0.948, 1.21], after: [4.44, 4.32, 4.63] }
        - { name: "A Standard connection's p99 with one member's Bulk to hyperion, ms", key: "link-one-member-standard-p99-ms", unit: "ms", better: lower, before: [0.611, 0.388, 0.649], after: [0.616, 0.494, 0.69] }
        - { name: "Segments titan retransmitted an arm with two members to hyperion", key: "link-two-members-titan-retrans", better: lower, before: [3.5, 2, 5], after: [452, 373, 539] }
      note: "x43-link on X43's lab branch (42a9858f): serve on titan (Standard and Bulk) and europa (Bulk, the second member), drive on hyperion over the lab's gigabit switch. Standard 64-byte requests at 2,000 a second, open loop, each answered with 1 KiB; Bulk 1 MiB writes under TCP_NOTSENT_LOWAT. The share is SO_MAX_PACING_RATE at a quarter of each member's own link; the gate unpaced until the member sent a Standard answer within the hold. 30 s measured an arm after 5 s warm-up, four rounds alternating, each figure [median, lo, hi] over the rounds (2026-12-25)."
  - id: "x43-whole"
    status: done
    title: "X43 leg 4: the reference cell beside a whole scan of Big at Bulk"
    needs: ["x43-device"]
    docs: ["../latency-levels.md#how-it-would-be-measured"]
    description:
      why: "Whether the gate keeps the reference cell within W7's budget beside a whole scan while Big alone reads at least three quarters of its unpaced rate is the design's central clause, and unmeasured on the engine."
      what: "M23's harness on the lab: the cell beside a whole scan of Big and Big alone, today's pace against the gate at leg 2's hold and depth against the pace lifted, in twelve side-rounds."
      details: "Run 2026-12-25 (`shoal-spike-scan/results/x43/whole-*.md`), with no paced stream into Keyword: in the quick pass M23's 200 inserts a second kept titan's 970 EVO at about 740 writes a second, inside the 5 ms hold, and the gate never opened through Big alone (B 100,789 partitions a second, A 102,135, C 314,398). With nothing written B read Big alone at 0.995 of C and 5.92 times A, its gate open for 0.986 to 1.000 of its takes; beside the cell it was shut for 0.90 to 0.95 of europa's takes and 0.62 to 0.80 of the Zen1 members', its scan took A's 26.65 s, and the cell's read p99 rose 1.07 times during it against A's 1.06, within W7's budget, where C broke it (1.22)."
    acceptance:
      - feature: { text: "Predictions committed before the first run", test: "shoal-spike-scan/results/x43/predictions.md", status: "met" }
      - perf: { text: "The cell's read p99 during a whole scan of Big under the gate is within W7's budget of its p99 before the scan, 1.10 times at the median over rounds (cell-read-p99-ratio)", metric: "cell-read-p99-ratio", at-most: 1.10 }
      - perf: { text: "Big alone under the gate reads at least three quarters of its partitions a second with the pace lifted, C's 957,600 (big-alone-partitions-s)", metric: "big-alone-partitions-s", at-least: 718200 }
    performance:
      labels: ["A, today's pace (b1b871d6)", "B, the gate at 5 ms and depth 16 (42a9858f)"]
      metrics:
        - { name: "Big alone, partitions a second", key: "big-alone-partitions-s", better: higher, before: [160900, 159400, 162600], after: [952900, 938700, 960200] }
        - { name: "The cell's read p99 during a whole scan of Big over its p99 before it", key: "cell-read-p99-ratio", better: lower, before: [1.06, 1.02, 1.12], after: [1.07, 0.993, 1.12] }
        - { name: "The cell's read p99 during a whole scan of Big, ms", key: "cell-read-p99-ms", unit: "ms", better: lower, before: [3.76, 3.63, 3.95], after: [3.7, 3.56, 3.77] }
        - { name: "The cell's insert p99 during a whole scan of Big over its p99 before it", key: "cell-insert-p99-ratio", better: lower, before: [1.12, 1.08, 1.13], after: [1.04, 0.99, 1.13] }
        - { name: "A whole scan of Big beside the cell, s", key: "big-beside-cell-s", unit: "s", better: lower, before: [26.65, 26.2, 26.9], after: [26.65, 26.1, 27.2] }
        - { name: "Keyword alone, partitions a second", key: "keyword-alone-partitions-s", better: higher, before: [216400, 193300, 240700], after: [1840000, 1761000, 1899000] }
      note: "m23-lab.sh BIGCELL_ONLY on M23's side cluster (europa, titan, hyperion; tmdb held, performance), twelve side-rounds A C B B C A A C B B C A, 2026-12-25 06:33 to 11:21, PACED_RATE=0. C, the pace lifted (ceiling 64GiB, trickle 64GiB, device_time 1s): Big alone 957,600 [928,700, 972,500]; the cell's read p99 during the scan 4.24 [4.09, 4.50] ms, 1.22 [1.14, 1.35] times before; the whole scan 3.75 s. W7 judged as M23's exit: during over before in the same arm, at the median over rounds (m23-report.py by side). Each figure [median, lo, hi] over a side's four rounds."
---
# X43's lab branch and its legs

X43's work as planned on 2026-12-24, as the user decided it: the lab branch first, then the four legs. The device's
and the link's legs are standalone programs, so each grid cell takes seconds rather than a whole scan of `Big`; the
cpu's leg runs in process on europa; and the whole's leg runs on M23's harness at the hold and depth the device's leg
picks, which is its one arrow besides the branch.
