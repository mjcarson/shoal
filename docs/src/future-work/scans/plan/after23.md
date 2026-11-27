---
id: "after23"
title: "After M23"
group: "scans-plan"
needs: ["M23"]
docs: ["../milestones.md#beside-the-gates", "../whats-left-todo.md#the-work-beside-the-gates"]
nodes:
  - id: "O149"
    title: "O149 Larger WAL segments: 40 MiB the default"
    status: done
    docs: ["../../../appendix/optimizations.md#o149-larger-wal-segments-keep-a-tablets-records-together-four-times-longer"]
    description:
      why: "A merge writes one WAL segment into one block, so at 10 MiB segments a tablet's records lay in short stretches and a Zen1 host's scan missed W12's cost budget by far."
      what: "`replication.segment_bytes` defaults to 40 MiB, or half of `retained_bytes` where that cannot hold two, with no foreground figure disjointly worse and a restarted node catching up as fast."
  - id: "w12-rate"
    title: "W12's rate read again at O149's segments"
    status: done
    needs: ["O149"]
    docs: ["../milestones.md#beside-the-gates", "../../../appendix/optimizations.md#o149-larger-wal-segments-keep-a-tablets-records-together-four-times-longer"]
    description:
      why: "At M23's exit the 75 ms share bought a 970 EVO about 20 MiB a second, not the plan's 32, and the user kept it, its rate to be read again at O149's segments."
      what: "Read again in O149's rounds: at 40 MiB segments the share buys a Zen1 host's 970 EVO 26.7 MiB a second, against 13.9 at 10 MiB."
  - id: "O147"
    title: "O147 A shard's io_uring workers off its cpu, own kept"
    status: done
    docs: ["../../../appendix/optimizations.md#o147-each-shards-io_uring-workers-run-on-the-shards-own-cpu"]
    description:
      why: "Every shard's io_uring workers ran on its own cpu, so each WAL batch's sync preempted its shard's loop, a foreground step as much as a scan's."
      what: "Built as F139's `resources.io_worker_cpus` and measured, not taken as the default: off their cpus the Zen1 shards waited a tenth as long, but the cell lost a quarter of its inserts."
  - id: "O170"
    title: "O170 Every shard's blocking thread on one shard's cpu"
    status: done
    needs: ["O147"]
    docs: ["../../../appendix/optimizations.md#o170-every-shards-blocking-thread-runs-on-the-first-shards-cpu"]
    description:
      why: "Every shard's glommio blocking thread ran on the first shard's cpu, so that shard was preempted by all five shards' renames, removes and other file work."
      what: "Built with F139: each shard's blocking thread goes where its io_uring workers go, too small to measure apart, and an opt-in with them, since `own` stays the default."
  - id: "O171"
    title: "O171 Syncs from fewer cpus, fewer queues"
    optional: true
    helps: ["O147"]
    docs: ["../../../appendix/optimizations.md#o171-a-nodes-syncs-sent-from-fewer-cpus-go-through-fewer-of-its-drives-queues"]
    description:
      why: "With five shards' io_uring workers on two cpus every WAL sync went through two of a 970 EVO's hardware queues, and a Zen1 node's WAL batch took 16.5 ms where it took 12.0."
      what: "Once a remedy is chosen with the user, a node's syncs keep enough of its drive's queues with the workers off the shards' cpus, so O147's move can be weighed as a default again."
  - id: "polled-queues"
    title: "X44 Polled NVMe queues, the WAL apart, priced"
    status: in-progress
    docs: ["../host-settings-priced.md", "../spikes.md#x44-polled-nvme-queues-and-the-wal-apart-priced", "../milestones.md#beside-the-gates"]
    description:
      why: "A scan's archive reads share their device with the WAL's synced flushes, one of W42's factors against ScyllaDB, and each read completes by an interrupt rather than on glommio's poll ring."
      what: "Once priced on the rebuilt walk, an operator knows what polled NVMe queues on a host, and a WAL on a device apart from the archives, buy a scan and the foreground beside it."
    acceptance:
      - feature: "Each side ran its setting and only it: on B every archive drive and the Zen1 hosts' `/xfs` volume read `io_poll` 1 and their controllers took fewer interrupts a request, on C the Zen1 hosts' WAL flushes landed on the null device, and every host matched its snapshot after the run"
      - performance: "Twelve side-rounds of a Big round and a cell round, `A C B B C A A C B B C A`, each figure quoted by side with its median, its range and whether the ranges are disjoint"
      - feature: "The record sets each setting's effect on the scan and on the cell against the predictions written first, and Tuning says what an operator should do"
---
# After M23

The work placed after M23 on [the milestones page](../milestones.md#beside-the-gates), where it could first be measured on the rebuilt walk.
