---
id: "latency-levels"
title: "Latency levels a request names"
group: "scans-plan"
docs: ["../latency-levels.md", "../whats-left-todo.md#latency-levels-a-request-names"]
nodes:
  - id: "X43"
    title: "X43 Latency levels, priced"
    status: done
    needs: ["I449", "x43steps"]
    docs: ["../spikes.md#x43-latency-levels-priced"]
    description:
      why: "A scan's pace binds on an idle cluster, its devices' share and a quarter of its link with nothing else on them, and whether a lowest level could take what the others leave and still keep W7's budget is unmeasured."
      what: "Each level's mechanism is priced on the lab: the latency ring is built, a Critical level must reach the connection's reader and relay, a device's gate holds by its kind (0.5 ms Optane, 5 ms 970 EVO) while a disk keeps today's pace, and a link keeps F147's share."
      details: "Reported 2026-12-25 (`docs/src/future-work/scans/latency-levels-priced.md`, its predictions in `shoal-spike-scan/results/x43/predictions.md`). Legs 2 and 3 ran as standalone programs and legs 1 and 4 on a lab branch never merged (`target/lab/x43/wt`, `x43-spike`), by the user's decision of 2026-12-24. The whole, on M23's cluster with nothing written, read Big alone at 0.995 of its unpaced rate under the gate and kept the cell within W7's budget beside a whole scan; 200 inserts a second across three members kept the gate shut. Found: O250, O251; what a WAL's syncs count for is a question for Q63."
    acceptance:
      - feature: { text: "Each leg's predictions are committed before its first run", test: "shoal-spike-scan/results/x43/predictions.md", status: "met" }
      - feature: { text: "The record answers each of the spike's three clauses with figures: a device's gate on each kind of device, the latency ring's 20 µs, and a link's gate where two members answer one client", test: "docs/src/future-work/scans/latency-levels-priced.md", status: "met" }
      - feature: { text: "spikes.md's X43 says Reported, and latency-levels.md and Q63 carry what it settled", test: "docs/src/future-work/scans/spikes.md", status: "met" }
  - id: "Q63"
    title: "Q63 Which latency levels a request names"
    status: done
    needs: ["X43"]
    docs: ["../contract.md#questions-to-answer", "../latency-levels.md#questions-for-q63"]
    description:
      why: "M40 cannot be built until it is decided which levels a request may name, which each kind of request takes by default, who may name the highest, and what a scan's pace becomes."
      what: "Settled with the user on X43's figures: the levels, their defaults, Critical's grant and what a request past its grant meets, and the pace's settings as a floor's."
      details: "Settled 2026-12-25 with the user on X43's figures (`docs/src/future-work/scans/contract.md`, its Q63 record): three levels; ordered scans Standard and aggregates Bulk by default; `critical` a privilege granted by name alone, never in `all`; a level past its grant refused by name; every WAL sync Standard I/O at its device's gate; a 5 ms hold on every solid state device unless a node sets `levels.bulk.hold`, a learned one filed as O252; a disk at today's pace at best effort, O251 left optional; every level's `ioprio` a level of best effort, by design; and the pace's keys under `levels.bulk`, the old `scans.*` ones refused by name at a node's start, which the user took as the option best for the long term."
    acceptance:
      - feature: { text: "contract.md's Q63 row says Settled, and its record answers each of W43's questions for Q63 with its evidence", test: "docs/src/future-work/scans/contract.md", status: "met" }
      - feature: { text: "latency-levels.md's design and its Questions for Q63 say what was decided, each old claim struck beside the new", test: "docs/src/future-work/scans/latency-levels.md", status: "met" }
      - feature: { text: "M40's steps carry the decisions, and O251 and O252 are placed", test: "docs/src/future-work/scans/plan/m40steps.md", status: "met" }
  - id: "M40"
    title: "M40 Latency levels a request names"
    status: "done"
    needs: ["m40steps"]
    docs: ["../milestones.md#m40-latency-levels-a-request-names", "../latency-levels.md"]
    description:
      why: "A scan is held to its pace whether anything competes with it or not, and every query is at one priority, so a client cannot say a get is urgent or a scan can wait."
      what: "A request names Critical, Standard or Bulk, Standard the default of queries and ordered scans and Bulk of whole scans, listings and aggregates, and each resource orders them: on a solid state device a scan at Bulk takes whatever the others leave and is held to a floor only while they are there, and a disk and a link keep today's pace."
      details: "Q63 settled its choices with the user on 2026-12-25 (docs/src/future-work/scans/contract.md, its Q63 record). Delivered 2026-12-28 as F173 to F181: a request's level on the wire behind wire 30 and the critical grant (F173), a shard's loop and queues by level (F174), a solid state device's gate by level (F175) and each SQE's I/O priority (F176), a link's Bulk answers at F147's share (F177), a shard's scan places and budget by level (F178), the object store by level (F179), the bench's levels and a node's figures by level (F180), and a Critical read on glommio's latency ring (F181). Its exit (m40-exit.md, 2026-12-27) met rows 1, 2 and 4 and measured row 3 unmet (a Critical get's p99 beside Standard saturation 631 µs against 350). Decided with the user on 2026-12-27 (m40-exit.md's decisions): delivered with row 3 recorded unmet, O253 and O254 left optional; F177's quarter of a link kept, X46 filed after M40; O255 and item 548 after delivery; item 549's cause isolated before delivery (i549-cause: the rebuild's own I/O at its unpaced rate, on a volume whose gate sees too few Standard I/Os to shut), which the user chose on 2026-12-28 to deliver with, filed."
---
# Latency levels a request names

The user's proposal after M27's exit, on 2026-11-22: a request names its latency need among a few levels, so a scan is
slow only where something faster needs what it would take, and queries are not the highest priority by default.
[W43](../latency-levels.md) is the design, [X43](../spikes.md#x43-latency-levels-priced) prices it on the lab,
[Q63](../contract.md#questions-to-answer) settles its choices with the user and [M40](../milestones.md#m40-latency-levels-a-request-names)
builds it. ~~Nothing of it is built, and none of it is to be before M27 is delivered and Q63 is settled.~~ Q63 was settled
2026-12-25 ([the record](../contract.md#q63-the-latency-levels-a-request-names-2026-12-25)), and M40 was delivered on
2026-12-28 ([its exit and the decisions](../m40-exit.md#decided-with-the-user-2026-12-27)).
