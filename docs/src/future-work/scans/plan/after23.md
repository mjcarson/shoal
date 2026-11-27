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
  - id: "F170"
    title: "F170 A table arm offered at a rate"
    status: done
    docs: ["../../../features/bench-offered-rate.md"]
    description:
      why: "The bench's main load was a closed loop, so a faster cluster was sent more: X44's side C ran the reference cell at twice side A's load and through its feed, and no two sides met one foreground."
      what: "`--rate rw50=5800,insert100=2500` offers each named workload's table arms at a rate on F72's schedule, latency from each slot, a second of each worker's share in flight; the capture and `bench show` carry the rate, and a spec naming none digests as before."
    acceptance:
      - unit: { text: "A spec naming no rate digests as before; an offered arm carries its rate and a second of each worker's share in flight; a rate for a workload not run, of zero, or at a bundle past one is refused", test: "shoal-loadgen/src/spec.rs::a_spec_naming_no_rate_keeps_its_digest", status: met }
      - unit: { text: "`--rate` reaches the spec and its arms, and an entry that is not workload=rate is refused at the line", test: "shoaladm/src/bench/args.rs::a_rate_flag_offers_the_workloads_it_names", status: met }
      - integration: { text: "A whole `bench run` against a node in process sends the offered arm at its rate, keeps the rate on the captured arm and prints it", test: "examples/bench_dataset/tests/offered_rate.rs::an_arm_offered_at_a_rate_sends_at_it", status: met }
  - id: "polled-queues"
    title: "X44 Polled NVMe queues, the WAL apart, priced"
    status: done
    needs: ["F170"]
    docs: ["../host-settings-priced.md", "../spikes.md#x44-polled-nvme-queues-and-the-wal-apart-priced", "../milestones.md#beside-the-gates"]
    description:
      why: "A scan's archive reads share their device with the WAL's synced flushes, one of W42's factors against ScyllaDB, and each read completes by an interrupt rather than on glommio's poll ring."
      what: "Priced on the lab: polled NVMe queues bought a scan and the cell nothing and oopsed 7.0.0-34 through LVM (item 465); a WAL apart cut a whole scan beside the cell to 0.55 times as long and the cell's insert p99 to a quarter. Tuning says so."
    acceptance:
      - feature: { text: "Each side ran its setting and only it: on B every archive drive and the Zen1 hosts' `/xfs` volume read `io_poll` 1 and their controllers took fewer interrupts a request, on C the Zen1 hosts' WAL flushes landed on the null device, and every host matched its snapshot after the run", test: "shoal-spike-scan/results/x44/devices-report.md", status: met }
      - performance: { text: "Twelve side-rounds of a Big round and a cell round, `A C B B C A A C B B C A`, each figure quoted by side with its median, its range and whether the ranges are disjoint", test: "shoal-spike-scan/results/x44/big-report-AC.md", status: met }
      - feature: { text: "The record sets each setting's effect on the scan and on the cell against the predictions written first, and Tuning says what an operator should do", test: "docs/src/future-work/scans/host-settings-priced.md", status: met }
    performance:
      labels: ["A, the hosts as they were", "B (polled) or C (WAL apart)"]
      note: "Medians [low, high] of four side-rounds a side, X44 on the lab (2026-11-27): the Zen1 hosts on 7.0.0-44 under the performance governor, every side's cell offered one load. Each metric names the side it sets against A; C's WAL device is a null_blk in memory, an upper bound."
      metrics:
        - name: "WAL apart (C): whole scan of Big beside the cell, s"
          key: x44-scan-beside-cell-s
          unit: s
          better: lower
          before: [65.05, 49.6, 86.5]
          after: [36.0, 35.2, 36.5]
        - name: "WAL apart (C): Big alone, partitions a second"
          key: x44-big-alone-partitions
          better: higher
          before: [65360, 64260, 66210]
          after: [92740, 91960, 92950]
        - name: "WAL apart (C): the cell's insert p99 beside the scan, ms"
          key: x44-cell-insert-p99-beside-ms
          unit: ms
          better: lower
          before: [21.24, 18.35, 24.06]
          after: [5.335, 4.627, 6.835]
        - name: "WAL apart (C): the cell's read p99 beside the scan, ms"
          key: x44-cell-read-p99-beside-ms
          unit: ms
          better: lower
          before: [3.055, 2.775, 3.489]
          after: [3.191, 2.885, 3.477]
        - name: "WAL apart (C): the cell alone, rw50 insert p99, ms"
          key: x44-cell-alone-insert-p99-ms
          unit: ms
          better: lower
          before: [19.67, 17.01, 21.89]
          after: [3.069, 3.039, 3.119]
        - name: "Polled (B): whole scan of Big beside the cell, s"
          key: x44-polled-scan-beside-cell-s
          unit: s
          better: lower
          before: [65.05, 49.6, 86.5]
          after: [65.75, 49.0, 85.8]
        - name: "Polled (B): Big alone, partitions a second"
          key: x44-polled-big-alone-partitions
          better: higher
          before: [65360, 64260, 66210]
          after: [65330, 63600, 66020]
        - name: "Polled (B): node cpu a 1,000 partitions of Big alone, ms"
          key: x44-polled-node-cpu-ms
          unit: ms
          better: lower
          before: [89.31, 87.64, 90.5]
          after: [92.35, 91.54, 94.3]
        - name: "Polled (B): titan's controller's interrupts a completed request, Big capture"
          key: x44-polled-irq-per-request
          better: lower
          before: [0.916, 0.915, 0.918]
          after: [0.696, 0.692, 0.700]
---
# After M23

The work placed after M23 on [the milestones page](../milestones.md#beside-the-gates), where it could first be measured on the rebuilt walk.
