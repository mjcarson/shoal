# Tuning

[Configuration](../getting-started/configuration.md) says what every setting in `shoal.yml` **is**.
This page says what to set it to, and every piece of advice on it points at the row of
[Configuration and what each setting is worth](../performance/configuration.md) that it rests on.

That page is generated from a capture. This one is written by hand, and the split is deliberate: the
numbers go stale on their own schedule and are regenerated with `shoal-bench render`, while the
judgement about what they mean is written once and revised when it is wrong.

## Read the *Real?* column first

Nine sweeps produce nine recommendations whether or not any of them means anything. The last column
of the *What the data says* table is the gate: a setting whose fastest and slowest arms have
**overlapping** run intervals has not been shown to have a fastest and slowest arm, however far apart
their medians look. The frozen baseline spread 10.5% over five identical runs of identical code, so a
gap smaller than that is a coin toss with a decimal point.

**A `no` in that column is a finding, not a gap.** It says this workload's time does not go there,
which is worth more than a recommendation would have been: it tells you which knob not to spend the
afternoon on.

## Start here

Do not tune anything until you know which half of the mixture you are bound by. The isolating
workloads on [Table types](../performance/table-types.md) separate the read path from the write path;
[Access patterns](../performance/access-patterns.md) says whether you are past the knee of the
throughput curve, which is the condition under which **none** of the advice below applies, because
past the knee a latency is a measure of queue depth and not of work.

## If your writes are small and latency-bound

The intent log is the whole write path from the client's point of view: a write is acknowledged when
the durability barrier says so, and everything else is behind that.

- **`durability`** is the largest single decision. `Fsync` waits for the fdatasync; `Async`
  acknowledges once the kernel has taken the write, which is faster and means a write can be
  acknowledged and then lost to power loss. At most one fdatasync is in flight at a time, so
  concurrent writers group-commit behind the one already running and **the cost per write falls as
  load rises** — measure it under your own load, not under one writer.
- **`latency_sensitive.write_behind`** is the io_uring queue depth for that path. The writer stalls
  until a completion drains once this many writes are outstanding, so a low value serialises the
  write path outright. The shipped 128 is not a number anybody measured before F20; read the
  write-behind ladder and take the value where it flattens.
- **`latency_sensitive.buffer_size`** is a **floor** that gets rounded up to your device's O_DIRECT
  alignment, so setting it below the block size does nothing at all. It is no longer the buffer
  size: `StreamWriter` sizes each staging buffer to hold about eight of the widest record the last
  one held, between this floor and the `max_buffer_size` ceiling below
  ([F23](../features/self-sizing-staging-buffer.md)). ~~A record larger than the buffer is never
  batched with another one at all.~~ ~~Size it to a multiple of your widest row, not just past
  it.~~ **That is what the writer now does for you**, so raising this is only worth it if you want
  a larger *minimum* write at low load. The measurement behind the rule is the same five rungs run
  at 8 KiB and 64 KiB ([F22](../features/row-size-benchmarks.md)): the setting was worth **1.22× at
  64 KiB rows** (`256Ki` against `4Ki`, on run intervals that do not overlap) against 1.06× at
  1 KiB, and at 8 KiB rows a buffer holding *two* records was worth nothing over one holding none —
  the gain arrived at 8 to 32 records per buffer, which is why the rule is eight
  ([O34](../appendix/optimizations.md), [Row size](../tables/row-size.md)).
- **`storage.flush_interval`** bounds how long a shard whose queue never drains leaves a
  staged write unsubmitted, 1 ms by default. An idle shard never waits on it, and a write-heavy
  one fills its buffers well inside it, so it only matters for a trickle of writes under a flood
  of other traffic ([Resolved #36](../appendix/resolved/staged-tail-deadline.md)). **Nothing has
  measured it**: it is not in the configuration sweep yet ([Todos](../appendix/todos.md)).
- **`storage.loop_poll_budget`** bounds how long a shard's loop handles messages past its executor's last poll of
  its rings, 100 µs by default, so a burst never holds its logs' writes and syncs, its relays or its timers longer.
  `null` leaves the loop to its queue's preempt timer, 100 ms. On a Zen1 lab host the default ran saturated inserts
  1.50 times as fast as `null`, and every other arm within noise; a resident get's p99 was higher in 13 of 16 paired
  rounds, its ranges within ([Resolved #547](../appendix/resolved/log-io-held-by-a-burst.md#performance), [O259](../appendix/optimizations.md#o259-a-resident-gets-p99-at-the-loops-100-µs-poll-budget-higher-in-13-of-16-paired-rounds-on-a-zen1)).
- **`latency_sensitive.max_buffer_size`** is the ceiling that sizing stops at, 256 KiB by default,
  and it is the setting that matters if your rows are wide. Above it the writer is back to one
  record per DMA write and one DMA allocation per insert, with nothing left for the group commit to
  group — so if your rows are wider than a quarter of a mebibyte, this is the first setting to move.
  What it costs is memory: a writer may hold up to `write_behind + 1` buffers of this size at once,
  per table, per shard, and `write_behind` defaults to 128. Setting it equal to `buffer_size` turns
  the sizing off entirely, which is the way back to the pre-[F23](../features/self-sizing-staging-buffer.md)
  behaviour. **The sizing is captured** (`f23-staging-buffer`: +22.0% at 64 KiB rows for the shipped
  floor, and the whole `latency_buffer` sweep flattening from 1.225× of spread to 1.010×). **Its
  interaction with `write_behind` is not**, and nothing sweeps `max_buffer_size` at all.

## If you are ingesting in bulk

Throughput, not service time, so read the `queries/s` column rather than the percentiles.

- **`intent_log_size`** decides how often compaction runs. A larger log compacts less often and holds
  more unarchived data, which is a recovery-time cost rather than a steady-state one.
- **`throughput_sensitive.*`** is, today, not the dial it looks like:
  [item 71](../appendix/known-issues.md) records that it reaches the archive *map's* intent log and
  not the archive writers themselves, which use glommio's defaults. The sweep is on the page and it
  is expected to be flat. Do not spend time on this section until that item is closed.
- **`throughput_sensitive.archive_pass_interval` and `archive_pass_bytes`** pace the archive passes
  that reclaim the space a rewritten row leaves behind
  ([O74](../appendix/optimizations.md#o74-a-zen1-nodes-compactor-falls-hundreds-of-jobs-behind-under-the-bench)).
  A pass copies the live rows out of every archive under `archive_pass_live_percent` live (half
  by default). A longer interval lets archives
  get deadder first, so each pass copies less for the same space, and holds more dead bytes on
  disk meanwhile. The budget bounds how long one pass holds the compactor, and so how long a
  snapshot cut queued behind it waits. On the lab's Zen1 nodes under a rewrite-heavy bench,
  5 minutes against 1 minute moved throughput and p99 within the runs' noise.
- **`throughput_sensitive.fragment_min_bytes` and `fragment_max_chain`** decide which sorted
  partitions a merge writes as a fragment rather than rewriting
  ([F61](../features/fragmented-partitions.md)). A longer chain rewrites a growing partition less
  often and makes every cold read of it read and fold more records. A smaller minimum chains more
  partitions, and the half-the-base rule consolidates a small one again after a fragment or two.
  `fragment_max_chain: 0` writes every partition whole, as before F61. An inventory names both in
  its `replication:` block.
- **`throughput_sensitive.max_record_bytes`** (1 MiB) bounds every record a merge writes of a sorted
  partition: one past it is written as a base and the pieces its rows continue in
  ([F133](../features/bounded-records.md)). A smaller bound holds a scan's page to a shorter step at a
  read and an index slot more a record; below 64 KiB it is read as 64 KiB. An inventory names it in
  its `replication:` block.
- **`networking.max_frame_bytes`** bounds one batch, and a frame length is used as an allocation size
  before the body arrives — so it is a bound on what one client can make a shard allocate as much as
  it is a bound on a batch. Lower it if you do not trust your clients; the sweep says what it costs
  a client that batches.
- **`networking.stream_frame_bytes`, `max_request_body_bytes` and `max_assembling_bytes`**
  ([F73](../features/bodies-across-frames.md)) are the stream settings: the payload of a streamed
  answer's data frames (1 MiB, X11's), the longest bundle assembled from a stream (the frame, and a
  cluster node may not raise it while item 208 is open), and the bytes one shard's connections may
  hold in bundles being assembled (four bundles). None needs setting for tables; the first is the
  one worth moving, smaller for a connection whose small answers must not wait behind a mebibyte.

## If your rows are wide

Read [Row size and what it costs](../tables/row-size.md) first — it says which parts of this are
measured and which are argued. ~~For this section the honest answer is *none of it is measured at the
width it matters at*.~~ **Most of it is measured now**, by `f22-row-size`: the width axis with its
64× hole filled, swept at three mixtures and two load depths, plus the `latency_buffer` rungs above
the buffer ([F22](../features/row-size-benchmarks.md)). The order of these two bullets has swapped,
because the capture said the second one is much the larger lever — and the second one has since
mostly stopped being your job at all
([F23](../features/self-sizing-staging-buffer.md)), which is what the numbers behind it bought.

- **Keep the load depth down — this is the biggest thing on the page.** At 512 KiB rows, going from
  thirty-two outstanding queries to one takes the read p50 from 360.04 µs to 119.37 µs and the p99
  from **16.85 ms to 201.54 µs**. At 4 MiB it is 20.72 ms down to 1.15 ms. Nothing else here is worth
  a factor of eighteen. The p99/p50 spread at depth 32 peaks at **52×** around 128 KiB rows and is
  1.3–2.5× at every width at depth 1, so if your wide-row tail looks pathological, look at your queue
  before you look at the server. (This bullet used to blame the response relay
  ([O35](../appendix/optimizations.md)); the depth ladder showed the queue accounts for all of it,
  and that entry has been demoted.)
- ~~**Size `latency_sensitive.buffer_size` to a multiple of your widest row.**~~ ~~Above your widest
  row.~~ **The writer sizes its own buffer now** ([F23](../features/self-sizing-staging-buffer.md)),
  to about eight of the widest record it last held. What is left for you is
  `latency_sensitive.max_buffer_size`, the ceiling that sizing stops at — **and only if your rows
  are wider than its 256 KiB default**, because above the ceiling the old behaviour is still exactly
  what happens: one DMA write and one DMA allocation per insert. Raising it costs up to
  `write_behind + 1` buffers of that size per table per shard. The measurement that produced the
  rule is the same one this bullet used to quote: above your widest row is not enough — at 8 KiB
  rows `16Ki` and `4Ki` are within noise of each other and the gain shows up at `64Ki` and `256Ki`,
  worth **1.22×** at 64 KiB rows.
- **Read `payload/s`, not `queries/s`.** Past the point where the per-byte cost dominates, queries a
  second must fall as the rows widen and that is arithmetic rather than a regression. A falling
  `queries/s` with a flat `payload/s` is the system working.
- **Consider a projection instead of a narrower row.** [Projections](../features/projections.md)
  reduce what a get copies and what the wire carries without changing what is stored, and they are
  the only lever here that is measured.

## If you are read-mostly with a working set larger than memory

- **`resources.memory` is a per-shard budget**, not a node-wide one. A twelve-shard server at `4Gi`
  is holding 48 GiB. This is the single most common way to size a deployment wrong by an order of
  magnitude. The deployment tool made exactly this mistake until
  [#149](../appendix/resolved/node-memory-budget.md): it now writes the inventory's memory as
  `resources.node_memory`, which the server judges against the process's resident memory. Set
  `node_memory` yourself to size a node rather than a shard, and leave headroom under the host's
  memory for the allocator.
- **`node_memory` has a floor.** A node holds memory no row does - its executors and their rings,
  its groups, its indexes, the allocator's pages - and a budget below that can never be kept by
  evicting rows. A node whose resident set at ready, less its rows and with object work and scans
  carved out, already reaches `node_memory` refuses to start and names the figure to raise it past.
  One that crosses its floor later logs a WARN every ten seconds at most ("past its memory by more
  than its rows hold"), counts `floor checks` in `cluster stats`, and keeps an eighth of each
  shard's row budget resident rather than evicting at every check
  ([item 338](../appendix/resolved/resident-floor-reserve.md)). Either is a budget set too low for
  the node.
- The memory sweep is a **cliff**, not a curve: flat while the working set fits, stepping once a read
  has to find its partition on disk. The number to take off it is *where the step is*, and if no rung
  steps, the capture's working set fit inside the smallest limit measured and the cliff is somewhere
  the sweep did not go.
- Exceeding the limit evicts 40% of current usage, and a partition cannot be evicted until its
  generation has been compacted — so a server that is evicting is doing compaction work as well as
  read work, and both show up in the same latency.

## If you are sizing a machine

- **`resources.cores`** sets the shard count. Read the scaling curve for where it stops rising rather
  than for what it reaches, and note the confound the page states: the benchmark client shares the
  machine, so the low end of that curve runs under less contention than the high end and the curve
  flatters small configurations. On a machine where the client is elsewhere, expect the high end to
  do better than the chart shows.
- **`exclude_cores` filters on the physical core id**, so excluding one removes both of its SMT
  threads. The committed `shoal.yml` excludes four cores to leave the benchmark client somewhere to
  run; a production deployment usually should not.
- ~~Changing the shard count against an existing data directory is **refused** — `StorageMeta::claim`
  keys a directory to the count that wrote it. Plan the count before the first write, or migrate.~~
  Changing the core count against an existing data directory **rehomes it at the next start**
  ([F47](../features/local-rehome.md)): the vanished executors' files are moved onto the ones that
  remain before a shard starts, and the start is held for as long as that takes -
  `cluster.rehome.millis` on the `rehome` benchmark group is the hold. On a cluster node the
  count cannot pass the slots the directory claimed (`cluster.slots`, one per core unless set at
  the first claim), so a node that may grow claims its headroom then; past it, replace the node.

## If a node scans while it takes writes

[X44](../future-work/scans/host-settings-priced.md) priced two host-level choices on the lab (2026-11-27). Its
reference cell was offered one load on every side, beside whole scans of a table of three million partitions.

- **Put the WAL on a device of its own, if the host has one.**
  - *How.* Point `storage.default.filesystem.latency_sensitive.path` at it and leave `throughput_sensitive.path` on
    the archives' device.
  - *Why.* Every synced write flushes the device its WAL is on. When that is the device a scan reads, the scan's reads
    wait behind the flushes.
  - *What it bought.* With the flushes moved off the 970 EVOs a scan read, a whole scan beside the cell took 0.55
    times as long. A scan beside only a light stream of writes read 1.42 times as fast. The cell's insert p99 fell
    from about 20 ms to 3 to 5.
  - *How far to trust it.* The lab's device apart was in memory, an upper bound. A real second SSD still pays its
    own flush a sync, so expect the scan's gain in kind and a smaller one for the inserts. A drive with power-loss
    protection, whose flush costs little, comes closest.
  - *What moves with it.* The `latency` root holds the archive maps and the control log too, so size the device for
    them.
  - *What it does not buy.* The foreground's reads beside a scan wait as long, since the scan's share of its device's
    time (~~`scans.device_time`~~ `levels.bulk.device_time`) is the same, only spent faster.
  - *Since [F175](../features/latency-levels-at-a-device.md)* every WAL batch and sync counts as Standard I/O on its
    device, which shuts a solid state device's gate to Bulk for its hold. With the WAL on the scan's device a
    writing foreground keeps the gate shut and a scan is held to its floor; on a device of its own the archives'
    device opens between gets' reads, and a scan reads there unpaced.
- **Don't turn on polled NVMe queues for Shoal.**
  - *What they bought.* At `nvme.poll_queues=4` they bought a scan and the cell nothing measurable, and cost 3% more
    node cpu a partition: glommio's executors spin while polled reads are in flight.
  - *How they are set.* They must be set when the drive is probed, which for a root drive means the kernel's command
    line and a reboot. A controller reset keeps the queues it was probed at.
  - ~~*The risk on LVM.* With the archives on an LVM volume, a polled read crashed Ubuntu's 7.0.0-34 kernel in
    device-mapper. 7.0.0-44 ran clean through the run, but one clean run is not a clearance.~~
  - *On LVM, Shoal never polls.* Glommio never polls a stacked device, an LVM or md volume or a partition of one,
    whatever its drive was booted with ([Resolved #465](../appendix/resolved/polled-reads-through-device-mapper.md)).
    Poll queues reach only archives on a plain partition.
  - *Other programs on the host.* A polled read through device-mapper that the drive must split, past its request
    size, oopses the kernel when the read is marked `REQ_NOWAIT`. The thread dies holding an RCU read lock, which
    stalls the host until it is powered off. Under a reproducer
    (`shoal-spike-scan/results/x44/kernel/i465-repro.sh`):
    - Ubuntu's 7.0.0-34 and 7.0.0-38 oopsed within three seconds reading files on XFS on LVM.
    - 7.0.0-42, 7.0.0-44 and 7.0.0-48 ran those reads 30 minutes clean on two hosts each, since 7.0.0-41's "iomap:
      don't make REQ_POLLED imply REQ_NOWAIT".
    - 7.0.0-48 still oopsed within a second reading the LVM volume itself (`O_DIRECT` on `/dev/mapper/...`), whose
      polled reads the block layer still marks `REQ_NOWAIT`.

    **No kernel tested is cleared to poll through device-mapper.** Boot poll queues only where nothing polls an LVM
    or other device-mapper volume. A program that must poll files on XFS over LVM needs 7.0.0-41 or later, and
    never polls the volume itself.
- **Know what your SSD's power states cost a sparse read.** Under the kernel's default autonomous power state
  transitions (`nvme_core.default_ps_max_latency_us`, 100 ms), the lab's 970 EVO answers a 4 KiB read in about
  120 µs while kept busy, about 0.4 ms after 120 ms idle, and about 14 ms after 300 ms or more, a disk seek's time
  ([Resolved #467](../appendix/resolved/scan-cost-taught-by-device-wakes.md)).
  - *What Shoal does about it.* A scan read placed on a solid state device its scans left idle 50 ms or more, with no
    foreground read in flight, may be waking it, and teaches the device's pace nothing ~~.~~ unless it answered as an
    awake drive does, within twice what its bytes were learned to cost
    ([Resolved #488](../appendix/resolved/scan-cost-unlearned-past-a-wake.md)). A rotational disk's reads always
    teach.
  - *What it still costs.* A get of an archived row on a drive left idle pays the wake itself, and so does a scan's
    sparse read. Where those latencies matter more than the drive's idle power, turn the states off for the drive
    (`echo 0 > /sys/class/nvme/nvme0/power/pm_qos_latency_tolerance_us`, or `nvme_core.default_ps_max_latency_us=0` on
    the kernel's command line). The lab leaves them on, so its figures are a default host's.

## What none of this can tell you

**How two settings behave together.** Each knob is swept against a fixed reference of every other, so
an interaction — a write-behind depth that only pays off at a large buffer — appears as two flat
sweeps. This is the same cross-not-cube trade [F17](../features/workload-grid.md) makes for the grid.

**Anything about your hardware.** A buffer size is rounded to your device's alignment and the shard
curve is a curve in one box. The shapes may transfer; the numbers do not.

**What your workload costs.** The sweep runs one reference mixture — 1 KiB rows, an even read/write
share, thirty-two outstanding queries. If yours is 4 MiB rows at `r95`, start from
[Read/write mixtures](../performance/grid.md) and [Row size](../performance/row-size.md), and treat
the tuning advice here as the shape of the answer rather than the answer.

## Measuring your own

The sweep is a group, so you can re-run one half of it without spending a day:

```bash
# what exists, and what each would cost
cargo run -p shoal-bench --release -- list --groups

# the writer knobs alone, against your own shoal.yml
cargo run -p shoal-bench --release -- run --label mine --group conf/storage --conf my-shoal.yml

# then regenerate the page
cargo run -p shoal-bench --release -- render
```

Capture on a clean tree with the CPU governor set to `performance`; see
[Benchmarking](../performance/benchmarking.md) for why, and for what a capture taken any other way is
worth.

## Related

- [Configuration](../getting-started/configuration.md) — what each setting is
- [Configuration and what each setting is worth](../performance/configuration.md) — the measurements
- [F20. What each setting is worth](../features/configuration-sweeps.md) — how the sweep is built
- [Memory and eviction](../tables/memory-and-eviction.md) — what the limit actually governs
- [Row size and what it costs](../tables/row-size.md) — where the numbers behind the advice above come from, and which parts still have none
- [Benchmarking](../performance/benchmarking.md) — how to take a capture that means something
