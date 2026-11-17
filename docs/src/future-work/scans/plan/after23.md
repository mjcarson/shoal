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
  - id: "w12-rate"
    title: "W12's rate read again at O149's segments"
    status: done
    needs: ["O149"]
    docs: ["../milestones.md#beside-the-gates", "../../../appendix/optimizations.md#o149-larger-wal-segments-keep-a-tablets-records-together-four-times-longer"]
  - id: "O147"
    title: "O147 A shard's io_uring workers off its cpu, own kept"
    status: done
    docs: ["../../../appendix/optimizations.md#o147-each-shards-io_uring-workers-run-on-the-shards-own-cpu"]
  - id: "O170"
    title: "O170 Every shard's blocking thread on one shard's cpu"
    status: done
    needs: ["O147"]
    docs: ["../../../appendix/optimizations.md#o170-every-shards-blocking-thread-runs-on-the-first-shards-cpu"]
  - id: "O171"
    title: "O171 Syncs from fewer cpus, fewer queues"
    optional: true
    helps: ["O147"]
    docs: ["../../../appendix/optimizations.md#o171-a-nodes-syncs-sent-from-fewer-cpus-go-through-fewer-of-its-drives-queues"]
  - id: "polled-queues"
    title: "Polled NVMe queues, the WAL apart"
    docs: ["../milestones.md#beside-the-gates", "../scan-speed.md#the-levers-in-the-order-they-land"]
---
# After M23

The work placed after M23 on [the milestones page](../milestones.md#beside-the-gates), where it could first be measured on the rebuilt walk.
