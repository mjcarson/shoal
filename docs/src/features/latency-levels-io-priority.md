# F176. Each SQE's I/O priority by level

## Context

Before this step no read or write a node submitted set its SQE's `ioprio`, so a device whose scheduler orders requests
by priority saw every request at one, its thread's. [X43](../future-work/scans/latency-levels-priced.md) priced
the classes on its lab branch, where glommio's fork filled a task queue's `ioprio` into each disk operation's SQE
(`spike_queue_ioprio`). Its findings:

- The real-time class is refused to a process without `CAP_SYS_ADMIN` or `CAP_SYS_NICE`, which the lab's nodes lack.
- Bulk at idle cut a disk's Standard p99 beside an unpaced scan to 0.03 to 0.50 of best effort's, but kept no budget.
  mq-deadline serves an idle request only while no best-effort request waits, or once it has waited 10 s.
- On an NVMe switched to mq-deadline, idle only took Bulk's rate.

[Q63](../future-work/scans/contract.md#q63-the-latency-levels-a-request-names-2026-12-25) settled **a level of best
effort for every latency level**: Critical's the highest (0), Standard's the default and Bulk's the lowest (7). It
ruled out real time, which would put a Critical read ahead of System's WAL syncs, and idle on any device by default,
since idle cannot carry Bulk's floor ([O251](../appendix/optimizations.md#o251-a-disks-scan-reads-take-the-best-effort-class-where-idle-cuts-the-foregrounds-tail)
stays optional).

This is M40's fourth step (`m40-ioprio`, [W43's device section](../future-work/scans/latency-levels.md#a-device)).
Two choices were made with the user on 2026-12-26
([the record](../future-work/scans/contract.md#m40-ioprio-each-sqes-io-priority-2026-12-26)):

- **A scan page's reads carry their page's level, not the scan queue's.** F174 keeps every scan page's task and its
  walks in the scan queue whatever their level, since their yields need that queue's goal, and F175's gate counts
  their reads at the page's level. So glommio's fork has a scoped priority as well as a queue's.
- **The step is a feature of its own**, F176, rather than a part of F175.

## What it does

- **glommio's fork** (`d1085c4`, `glommio/src/io/priority.rs`):
  - `io::IoPriority` is the kernel's `IOPRIO_PRIO_VALUE(class, level)`. `IoPriority::DEFAULT` is 0, none of the
    request's own; `best_effort(level)` takes 0 to 7 and panics past them; `IoPriority::IDLE` is there for O251 and
    used by no level. It has no real time.
  - Every task queue has one, `DEFAULT` until `executor().set_io_priority(handle, priority)` sets another, so every
    queue made before is unchanged.
  - `io::with_io_priority(priority, future)` overrides the running queue's for that future's own polls, and puts back
    whatever was in force as each poll ends, so scopes nest.
  - `executor().io_priority()` is what a request made now carries: a scope's, or else the running queue's.
  - A source takes the priority in force as it is made (`Reactor::new_source`), and `queue_request_into_ring`
    copies it into the descriptor. `fill_sqe` writes it into the SQE after the op's prep, **for `Read`,
    `ReadFixed`, `ReadInto`, `Write` and `WriteFixed` alone**.
  - A task `spawn_local`'d inside a scope runs its first, inline poll at its own queue's priority: `spawn` takes
    the scope out around `spawn_and_run` and puts it back.
- **shoal** (`shoal-core/src/server/level_queues.rs`):
  - `io_priority(level)` is Q63's map, and `install`, which `Shard::new` runs before any table is built, sets
    Critical's queue and the scan queue to theirs:

    | Level | Priority | `ioprio` | Where its reads and writes run |
    | --- | --- | --- | --- |
    | Critical | Best effort 0 | 16,384 (`0x4000`) | `CriticalPriority`, and a Critical scan page and its walks |
    | Standard | None of its own: its thread's, best effort 4 at nice 0 | 0 | The loop's, medium and merge queues, the loader's own, and a Standard scan page (an ordered page by default) and its walks |
    | Bulk | Best effort 7 | 16,391 (`0x4007`) | `ScanPriority`, and a Bulk scan page and its walks |

  - `at_level(level, future)` is `with_io_priority(io_priority(level), future)`. A scan page's task
    (`shard/scan.rs`, at `ScanAsk::latency`) and a scan's walk (`shard/walk.rs`, `WalkClass::Scan` alone, at
    `WalkAsk::latency`) run under it. A driver's walk runs at the medium queue's, its level never read.
  - The high, medium and merge queues and the group WAL's tasks keep `DEFAULT`, as ~~the object executors' queues
    do~~ an object executor's foreground and apply queues do since [F179](latency-levels-in-the-object-store.md), whose Critical queue carries Critical's
    priority and whose background queue Bulk's.

## Design choices

- **A queue's priority, set once at the shard's start, and taken by a request as it is made.** A level's tasks
  already run in its queue (F174), so nothing on a request's path names a priority, and a source costs one `u16` it
  copies into its descriptor. A read made before a queue's priority changed keeps its own.
- **A scope for a task that runs in another level's queue**, used only by the scan's page and walk. It holds for the
  future's own polls, never for a task it spawns, so a loader read a page spawns runs at its own queue's level.
- **Standard carries no priority of its own**, as Q63 said: a node an operator runs under `ionice` moves its Standard
  I/O with it, and Critical and Bulk stay either side of best effort's default.
- **Only reads and writes carry one.** On a socket's send, receive and accept the field holds flags, and older
  kernels, 5.10 among them, refuse a nonzero one on an fsync, a fallocate, an open, a close and a statx. A sync's flush
  takes no priority from its SQE anyway, so a WAL's syncs, System's, are unchanged.
- **The executor's own SQEs carry none**: its eventfd wake-ups, timers and the link between its rings are made at no
  priority, whatever queue is running.

## Alternatives rejected

- **A thread's priority by `ioprio_set`.** It is one priority for a shard's thread, and a shard runs every level.
- **A priority argument on every read and write**, through shoal's storage and glommio's file types. A queue already
  names the level of everything run in it, and the scan's page and walk are the only tasks that run at another.
- **The scan queue's priority alone for a scan's pages** (the plan's first sketch). A Standard ordered page, or a
  Critical scan, would have read at best effort 7 while F175's gate counted it as Standard or Critical.
- **Real time for Critical, and idle for Bulk**: Q63's reasons, above.
- **A priority on syncs too**, as X43's branch set it. It changes nothing at the device and is refused by older
  kernels.

## Limitations

- **The lab's schedulers order nothing by level.** mq-deadline, on the lab's disks, reads an `ioprio`'s class alone
  (`enum dd_prio`), so every level is one queue there, and the NVMe's `none` reads nothing. A device orders by
  level only under a scheduler that reads a level within its class, as BFQ does, or under O251's idle class.
- ~~**The object store's I/O carries none** until m40-objects gives its executors' queues their levels.~~ Since
  [F179](latency-levels-in-the-object-store.md) an object executor's Critical queue reads at Critical's priority and its background queue, where every Bulk
  piece runs, at Bulk's.
- **A get parked on a load already in flight** waits for a read made at the level the load was started with; its
  answer is raised to the get's level since [Resolved #514](../appendix/resolved/waits-raised-to-their-waiters.md), its
  read's SQE is not.
- **The log's writes carry best effort 4 at nice 0, under a Critical read's best effort 0**, and its syncs carry none,
  so on a scheduler that reads a level within its class System's log is not above Critical
  ([item 539](../appendix/known-issues.md)).
- **A task the scan's page or walk spawns into the running queue** runs at the scan queue's priority, Bulk's, after its
  first poll as well as during it, ~~a page's read wave among them~~ but for a page's read wave, which takes its page's
  priority since [Resolved #520](../appendix/resolved/standard-reads-at-their-level.md).

## Invariants to uphold

- **Only a read's and a write's SQE carry an `ioprio`** (`UringOpDescriptor::carries_io_priority`). A new op
  joins the list only once the kernel reads the field as its priority.
- **A scoped priority never reaches a task spawned inside it**, its inline first poll included.
- **[`level_queues::install`](code:shoal-core/src/server/level_queues.rs::install) runs before any table is built**, and sets Critical's queue and the scan queue to their
  levels' priorities.
- **Every level's priority is a level of best effort**, or none: never real time, and idle on no device unless O251 is
  taken.
- **A task that serves a level other than its queue's runs under [`at_level`](code:shoal-core/src/server/level_queues.rs::at_level)**, or its reads carry its queue's.

## Performance

- **Each source** reads the running queue and the scope in one borrow of the executor's queues, which its making already
  took for the queue alone, and stores a `u16` when the priority is not `DEFAULT`.
- **Each SQE** adds a compare and a match on its op.
- **Each poll of a scan's page or walk** reads the executor's thread-local twice, to put its scope in and take it out.
- **No lab A/B was run.** The lab's schedulers would show nothing by level (*Limitations*), and the cost above is a few
  instructions a request. M40's exit (`m40-exit`) measures the levels whole ([the record](../future-work/scans/m40-exit.md)), with no figure by I/O priority, which the
  lab's schedulers do not read.

## Tests

| Test | Where | What breaks if the feature is reverted |
| --- | --- | --- |
| `a_read_in_each_levels_queue_carries_its_levels_io_priority` | `shoal-core/src/server/level_queues.rs` | A level's queue is left at no priority, a level's priority is not Q63's, or a read at it is refused |
| `a_scan_page_at_a_level_reads_at_its_level_in_the_scan_queue` | `shoal-core/src/server/level_queues.rs` | A scan page at Standard or Critical reads at the scan queue's priority, or the queue's is lost after it |
| `io::priority::tests::a_read_in_each_queue_carries_its_io_priority` | glommio's fork, `glommio/src/io/priority.rs` | A read's SQE carries no priority or another queue's, or the kernel refuses best effort 0 or 7 to a process with no privilege |
| `io::priority::tests::a_scoped_priority_overrides_its_queue_and_never_leaks` | glommio's fork | A scope is not honoured, reaches a spawned task's first poll, or outlives its future's poll |
| `io::priority::tests::only_reads_and_writes_carry_an_io_priority` | glommio's fork | A sync, a stat or a close carries a priority, or the executor's own wake-ups do |
| `io::priority::tests::an_unknown_queue_takes_no_io_priority`, `a_level_past_seven_is_refused` | glommio's fork | A priority is set on a queue that is gone, or a level the kernel refuses is made |

glommio's tests read each SQE back from a record `fill_sqe` keeps on its thread under `cfg(test)`. They pass on
tmpfs and with `GLOMMIO_TEST_POLLIO_ROOTDIR` on an Optane's XFS, where the reads are direct.
`glommio::executor().io_priority()` is what shoal's tests read, and glommio's prove it is what the SQE carries.
**No test catches the two call sites' scopes reverted** (`shard/scan.rs` and `shard/walk.rs`): every scan page
would read at Bulk's priority, which nothing a node answers shows.

## Related

- [W43. Latency levels a request names](../future-work/scans/latency-levels.md), its device section
- [X43. Latency levels, priced](../future-work/scans/latency-levels-priced.md), leg 2
- [F174. A shard's loop and its tasks by level](latency-levels-in-the-shard.md), whose queues carry the priorities
- [F175. A device's gate by level](latency-levels-at-a-device.md), which counts the same reads at the same levels
- [F181. A Critical read's completion on the latency ring](latency-levels-latency-ring.md), a second mark on a task
  queue that a source takes as it is made
- [O251](../appendix/optimizations.md#o251-a-disks-scan-reads-take-the-best-effort-class-where-idle-cuts-the-foregrounds-tail),
  idle for a disk's Bulk reads, optional
