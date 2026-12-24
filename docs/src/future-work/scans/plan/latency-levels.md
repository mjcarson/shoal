---
id: "latency-levels"
title: "Latency levels a request names"
group: "scans-plan"
docs: ["../latency-levels.md", "../whats-left-todo.md#latency-levels-a-request-names"]
nodes:
  - id: "X43"
    title: "X43 Latency levels, priced"
    status: "in-progress"
    needs: ["I449", "x43steps"]
    docs: ["../spikes.md#x43-latency-levels-priced"]
    description:
      why: "A scan's pace binds on an idle cluster, its devices' share and a quarter of its link with nothing else on them, and whether a lowest level could take what the others leave and still keep W7's budget is unmeasured."
      what: "Once run, each level's mechanism is priced on the lab: glommio's task queues and its latency ring for the cpu, a device's gate by level and the kernel's I/O priority, a link's gate or the host's queueing bands, and the reference cell beside a whole scan at Bulk."
    acceptance:
      - feature: "Each leg's predictions are committed before its first run"
      - feature: "The record answers each of the spike's three clauses with figures: a device's gate on each kind of device, the latency ring's 20 µs, and a link's gate where two members answer one client"
      - feature: "spikes.md's X43 says Reported, and latency-levels.md and Q63 carry what it settled"
  - id: "Q63"
    title: "Q63 Which latency levels a request names"
    needs: ["X43"]
    docs: ["../contract.md#questions-to-answer", "../latency-levels.md#questions-for-q63"]
    description:
      why: "M40 cannot be built until it is decided which levels a request may name, which each kind of request takes by default, who may name the highest, and what a scan's pace becomes."
      what: "Settled with the user on X43's figures: the levels, their defaults, Critical's grant and what a request past its grant meets, and the pace's settings as a floor's."
  - id: "M40"
    title: "M40 Latency levels a request names"
    needs: ["m40steps"]
    docs: ["../milestones.md#m40-latency-levels-a-request-names", "../latency-levels.md"]
    description:
      why: "A scan is held to its pace whether anything competes with it or not, and every query is at one priority, so a client cannot say a get is urgent or a scan can wait."
      what: "Once delivered, a request names Critical, Standard or Bulk, Standard the default of queries and Bulk of whole scans, and each resource orders them: a scan at Bulk takes whatever the others leave and is held to a floor only while they are there."
---
# Latency levels a request names

The user's proposal after M27's exit, on 2026-11-22: a request names its latency need among a few levels, so a scan is
slow only where something faster needs what it would take, and queries are not the highest priority by default.
[W43](../latency-levels.md) is the design, [X43](../spikes.md#x43-latency-levels-priced) prices it on the lab,
[Q63](../contract.md#questions-to-answer) settles its choices with the user and [M40](../milestones.md#m40-latency-levels-a-request-names)
builds it. Nothing of it is built, and none of it is to be before M27 is delivered and Q63 is settled.
