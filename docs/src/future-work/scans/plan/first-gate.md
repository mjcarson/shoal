---
id: "first-gate"
title: "Before the first gate"
group: "scans-plan"
docs: ["../whats-left-todo.md#before-the-first-gate"]
nodes:
  - id: "scans-contract"
    title: "Agree the contract, P20 to P26"
    status: done
    docs: ["../contract.md#before-m22-the-contract-agreed-2026-10-29"]
    description:
      why: "A scan reads a table while it is written, from copies that move, fail and restart, and what it promises had to be checkable against a history before any frame or reader was built."
      what: "P20 to P26 agreed as written: once, pages forward, read levels, what is not promised, explicit and granted, positions never places, ordered once, each beside its violation and its owning tests."
  - id: "X16"
    title: "X16 The walk beside the foreground"
    status: done
    docs: ["../walk-beside-the-foreground.md"]
    description:
      why: "No one had measured what a walk costs the foreground's tail, so the plan could not tell whether the walk's pages, its reads or its pace had to change first."
      what: "The walk as it stood missed W7's budget beside a scan of an archived table while holding its loop for microseconds, and a resident sorted table's captures held it up to 6.5 ms."
  - id: "X20"
    title: "X20 ScyllaDB's scan path at the source"
    status: done
    optional: true
    docs: ["../scylladb-scan-sources.md"]
    description:
      why: "W3's readings of ScyllaDB's scan path were taken from documents, not a pinned release, and what its own full scan costs its foreground on the lab was unknown."
      what: "Of W3's twenty claims two were wrong in part, neither changing the design; ScyllaDB's own scan read 40 to 52 times as fast as the walk and doubled the cell's p99."
  - id: "X37"
    title: "X37 A tablet's records together, priced"
    status: done
    docs: ["../tablet-records-together.md"]
    description:
      why: "M23's cost budget needed a tablet's records together on disk, and what writing merges in key order costs a merge, and how long its stretches last under churn, was unknown."
      what: "Merges written in key order are the layout: the sort costs a merge under half a percent of its time, and a fresh table's walk in runs reads about eleven partitions a device read."
  - id: "O139"
    title: "O139 A shed stream moves on"
    status: done
    optional: true
    docs: ["../../../appendix/optimizations.md#o139-a-scan-driver-asks-a-shed-tablet-again-where-another-tablet-would-be-answered"]
    description:
      why: "The bench's scan driver cannot know which shard hosts a tablet, so a shed stream asked for the same page again 2 ms later, about thirty sheds a page answered on X16's run."
      what: "A shed stream puts its tablet back on the scan's queue with its cursor and takes the next; X17 found it moved only europa's cpu a partition."
  - id: "Q62"
    title: "Q62 decided"
    status: done
    needs: ["X37"]
    docs: ["../contract.md#m23s-exit-measured-evidence-for-q33-q34-and-q37-and-q62-settled-2026-10-31", "../scan-speed.md#the-order"]
    description:
      why: "M23's cost budget asks at least ten partitions a device read, and whether merges in key order keep a churned table's tablets together that well, or blocks must be consolidated, was open."
      what: "Settled by M23's exit: no consolidation. After an hour's churn a tablet's records still read 10.6 partitions a device read at 10 MiB segments, and larger segments became O149."
  - id: "X17"
    title: "X17 A page rebuilt: its reads"
    status: done
    needs: ["X16"]
    helps: ["O139"]
    docs: ["../page-rebuilt.md"]
    description:
      why: "The plan did not know what reads in flight, runs in disk order and one operation a record each buy a page's archive reads, nor where a walked partition's cpu goes."
      what: "Runs in disk order over merges in key order read eleven and a half times the walk's rate and met W12's cost budget; reads in flight alone gave 3.2 times."
  - id: "X17b"
    title: "X17 A page rebuilt: plan, encodes, positions"
    status: done
    needs: ["X16"]
    docs: ["../page-rebuilt.md"]
    description:
      why: "Q33 and Q35 waited on what a plan step and encodes from the loop's second inbox buy against a page's capture, and what rows encoded on the shard cost against partitions."
      what: "The plan step held a page's loop a tenth as long at p99, and rows cost the shard 80 to 280 ns a row past partitions; saved positions had nothing to save."
  - id: "X18"
    title: "X18 Table reads paced by idle time"
    status: done
    needs: ["X16"]
    docs: ["../table-reads-paced.md"]
    description:
      why: "Q34 waited on which ceiling and trickle let a scan read a table's archives without moving the cell's tails past W7's budget, on each kind of device the lab has."
      what: "The ceiling is the pace and the trickle never engaged; no byte ceiling held the read p99 on the SSDs, so M23's plan paced scans by a share of each device's busy time."
---
# Before the first gate

The contract, W1's rows and the spikes the plan began with, all done: what M22 and M23 needed, drawn on [Before the first gate](../whats-left-todo.md#before-the-first-gate).
