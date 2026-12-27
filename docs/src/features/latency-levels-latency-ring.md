# F181. A Critical read's completion on the latency ring

## Context

[F174](latency-levels-in-the-shard.md) runs a Critical request's partition read in its shard's Critical task queue,
and [F179](latency-levels-in-the-object-store.md) a Critical object operation in its object executor's. Neither
changed where the read completes. glommio sends every disk read to its poll ring if the device polls and to its main
ring otherwise ([W43's reading](../future-work/scans/latency-levels.md#glommios-rings-and-queues-read-for-this)), and
`need_preempt` reads the latency ring alone. So a Critical read that completed while another queue's task ran stayed
unseen until that task reached its queue's preempt timer, 500 µs while `HighPriority` is busy, and the io poll after
it. F174's record named this as the third of the three waits a Critical get still had beside Standard gets at
saturation ([O253](../appendix/optimizations.md#o253-a-critical-request-waits-for-the-busy-queues-poll-at-each-wake)
has the other two).

[X43](../future-work/scans/latency-levels-priced.md#leg-1-the-cpu-a-critical-get-by-its-queue-and-its-ring) marked a
queue for the latency ring on a lab branch and measured a Critical get's p99 beside saturation fall from 1,125 µs to
806, 318 µs [316, 321] paired by run, with no difference alone. That made the ring a step of M40 rather than an
option. This is that step (`m40-latency-ring`).

## What it does

**glommio's fork marks a task queue's file reads for the latency ring** (`621d079`, on `ZeroCopyDmaStreamWriter`):

- `ExecutorProxy::set_latency_reads(handle, on)` marks a queue, or unmarks it. Every queue is made unmarked, and a
  queue that was removed is refused, as F176's `set_io_priority` refuses one.
- **A source takes its queue's mark as it is made**, in the same borrow of the executor's queues that takes F176's I/O
  priority (`current_source_io`), and keeps it on the source (`InnerSource::latency_reads`).
- **`Reactor::ring_for_source` sends a marked source's file read to the latency ring, whatever its device.** Its
  completion makes `need_preempt` true at once, so the task running yields at its next check (`yield_if_needed`, or
  a scan step's `yield_if_past`), the next io poll reaps it, and the read's task is woken.
- A write, a sync, an open and every other request keep their ring. No `with_io_priority` scope carries the mark.
- `executor().latency_reads()` says what a read made now takes, for tests.

**Shoal marks Critical's queues.** [`level_queues::install`](code:shoal-core/src/server/level_queues.rs::install),
which a shard and an object executor both call as they name their level queues, marks Critical's queue
(`CriticalPriority:<shard>`, `ObjectCritical`). So these complete on the latency ring:

- a Critical get's partition read, which F174 runs in Critical's queue;
- a Critical object operation's chunk reads, which F179 runs in its object executor's Critical queue.

A Critical connection's relays run in Critical's queue too (F174), but they read a socket, whose readiness is a
`PollAdd`, never a file read, so they keep the main ring.

**A measurement hook**,
[`faults::keep_critical_reads_on_main_ring`](code:shoal-core/src/server/faults.rs::keep_critical_reads_on_main_ring),
leaves the mark off for every executor made after it, read once as each names its queues. [`levels_timing`](code:shoal/tests/levels.rs::levels_timing)'s `main`
side uses it to time a Critical get on the main ring in the same build.

## Design choices

- **A queue's mark, taken by a source as it is made**, as F176's priority is. A level's tasks already run in its queue,
  so nothing on a request's path names a ring. A source copies one `bool`, and `ring_for_source` reads it.
- **File reads alone** (`SourceType::Read`). A Critical request waits on its read. Its write's log append is shared
  with its batch (W43's *What it breaks*), and writes, syncs and merges come in numbers that would make the ring
  preempt at every one.
- **Whatever its device.** A poll ring's completion is reaped only at the next io poll too, since `need_preempt` reads
  the latency ring alone, so a polled device's Critical read moves as well. Every ring registers the same buffer arena
  at the reactor's start, so a fixed read is valid on the latency ring.
- **Critical's queues alone, a shard's and an object executor's** (decided with the user, 2026-12-26). Critical is rare
  by its grant, which is what keeps the ring meaning something: every completion there preempts.
- **No scope** (decided with the user). A Critical scan's page and walk run in the scan queue and read on their
  device's ring. A page reads many chunks, and after a preemption the scan queue, at a hundred shares, would not run
  next anyway.

## Alternatives rejected

- **X43's map of queues to rings**, a thread-local looked up at each SQE (`spike_queue_latency_ring`). A hash lookup
  a request on every marked thread, and a borrow of the source map inside `fill_sqe`; the mark on the queue and the
  source costs a copy.
- **A ring chosen by the queue's latency goal** (W43's first sketch, `ring_for_source` reading the source's
  `IoRequirements`). Every shard queue has a goal, the scan queue's 100 µs among the shortest, so a goal would move
  every scan read to the ring. A mark names Critical's alone.
- **A ring per level**, and **every foreground read on the latency ring**: W43's
  [reasons](../future-work/scans/latency-levels.md#alternatives-rejected).
- **A scope that carries the mark**, for a Critical scan's page and walk: decided against, above.
- **Critical's writes on the latency ring too.** X43's branch moved them, but no Critical request's write was timed,
  and a Critical write's latency is its batch's sync.

## Limitations

- **Only the read's wait is taken.** A Critical get still waits for its frame's readiness, a `PollAdd` on the main
  ring reaped after the busy queue's timer, and for one more of the busy queue's polls at each wake of Critical's queue
  ([O242](../appendix/optimizations.md#o242-a-queue-woken-while-another-runs-waits-for-that-queues-next-poll)). Those
  are O253's two changes. Beside Standard gets at saturation a Critical get's p99 is 0.602 of the same get named at no
  level, not the half m40-shard asked.
- **A Critical scan's page and walk** read on their device's ring.
- **A Critical write, its sync and its WAL batch** keep their ring.
- **A get parked on a load already in flight** waits for the read that load made, on whichever ring its queue gave it
  (F174's limitation).
- **Many Critical reads make every completion a preemption.** Beside both loads Standard's rate with the Critical gets
  beside it was 0.967 [0.962, 0.984] of the control's on the latency ring, against 1.00 [0.969, 1.07] on the main ring,
  overlapping. The `critical` grant is what bounds it.
- **Measured on europa alone**, one shard on cpu 8 and the Optane, as X43's leg 1 and F174 were. The Zen1 hosts' cpus
  are not priced.

## Invariants to uphold

- **Only Critical's queues are marked** ([`level_queues::install`](code:shoal-core/src/server/level_queues.rs::install)): every completion on the latency ring preempts.
- **Only a file read moves** (`ring_for_source`'s `SourceType::Read` arm). A write, a sync or a socket's request
  there would preempt for work no Critical request waits on.
- **A source takes its mark as it is made**, never at submission, so a read made before a mark keeps its ring.
- **Every ring registers the same buffer arena** (`Reactor::new`), or a fixed read on the latency ring fails.
- **[`faults::keep_critical_reads_on_main_ring`](code:shoal-core/src/server/faults.rs::keep_critical_reads_on_main_ring) is read once, at `install`**, never on a request's path, and only a
  measurement sets it.

## Performance

**A Critical get, in process on europa (2026-12-27): the criterion is met, 197 µs where 20 were asked.**
[The record](../../../shoal-spike-scan/results/m40/latency-ring-report.md) is read by `latency-ring-report.py` beside
it, from `../shoal-benchmarks/shoal-spike-scan/results/m40/latency-ring.jsonl`.

- **The method** is F174's: [`levels_timing`](code:shoal/tests/levels.rs::levels_timing) (`shoal/tests/levels.rs`, ignored), built at `e7b035e6`.
  - Release, with one shard on cpu 8 (`SHOAL_TEST_EXCLUDE_CORES=0-7`), the client on cpus 12 to 14 and storage on
    the Optane.
  - The `performance` governor, with europa's tmdb node held for the run's fifteen minutes, and both put back after.
  - 200 gets a second for 20 s an arm, each of a cold partition the node has not read.
  - Three sides: the get named at no level (the control), the get at Critical with its read kept on the main ring
    (`main`), and the get at Critical on the latency ring. Each ran alone, beside Standard gets at saturation, and
    beside those and a Bulk scan's pages, in four runs ordered A B B A.
- **The figures**, in µs: medians over the runs with their ranges, and the difference paired by run.

  | Beside | Main ring p99 | Latency ring p99 | Main less latency, paired | Latency ring over the control |
  | --- | --- | --- | --- | --- |
  | nothing | 250 [247, 253] | 248 [246, 251] | 2.94 [−2.18, 4.05], overlapping | 0.968 [0.956, 1.02] |
  | Standard gets at saturation | 819 [759, 850] | 619 [594, 646] | **197 [165, 208]**, disjoint | 0.602 [0.581, 0.611] |
  | both | 1,095 [1,075, 1,115] | 861 [843, 863] | 243 [212, 254], disjoint | 0.613 [0.599, 0.616] |

- **The median moved more than the tail.** Beside saturation a Critical get's p50 fell from 609 µs to 391, 218
  [160, 223] paired, since nearly every read completed inside another queue's poll.
- **Against X43.** Its branch measured 1,125 µs on the main ring and 806 on the latency ring with the inbox and the
  read Critical but not the connection. Here the main side has F174's Critical relays, so it starts at 819. The latency
  ring's share of the control, 0.602, is X43's 0.60.
- **Standard's rate beside the Critical gets** was 0.987 [0.973, 1.02] of the control's beside saturation and 0.967
  [0.962, 0.984] beside both on the latency ring, against 1.01 and 1.00 on the main ring.
- **The cost on a request's path** is a `bool` copied as a source is made, in a borrow F176 already takes, and a branch
  in `ring_for_source`.
- **No lab A/B was run** on titan or hyperion, decided with the user: in process on europa, as X43's leg 1 was.

## Tests

| Test | Where | What breaks if the feature is reverted |
| --- | --- | --- |
| [`a_read_in_criticals_queue_is_submitted_on_the_latency_ring`](code:shoal-core/src/server/level_queues.rs::tests::a_read_in_criticals_queue_is_submitted_on_the_latency_ring) | `shoal-core/src/server/level_queues.rs` | Critical's queue is left unmarked or its read goes to its device's ring, or Standard's or Bulk's read moves to the latency ring. With `install`'s mark taken out it fails on Critical's mark |
| [`an_object_executors_critical_and_bulk_queues_carry_their_io_priority`](code:shoal-core/src/server/objects/lane/tests.rs::an_object_executors_critical_and_bulk_queues_carry_their_io_priority) (an assertion added) | `shoal-core/src/server/objects/lane/tests.rs` | An object executor's Critical queue is not marked, or another of its queues is |
| `executor::test::a_read_from_a_queue_marked_for_latency_reads_is_submitted_there` | glommio's fork, `glommio/src/executor/mod.rs` | A marked queue's read is not submitted on the latency ring, or an unmarked one's is. With the routing taken out it fails, the read on the main ring |
| `executor::test::a_write_from_a_queue_marked_for_latency_reads_stays_off_the_latency_ring` | glommio's fork | A marked queue's write or sync moves to the latency ring |
| `executor::test::latency_reads_on_an_unknown_queue_is_refused` | glommio's fork | A removed queue takes a mark, or a queue is made marked |
| [`levels_timing`](code:shoal/tests/levels.rs::levels_timing), its `main` side (ignored) | `shoal/tests/levels.rs` | The timing above, judged by nobody |

glommio's three tests read each ring's counts (`executor().io_stats()`) around a read and a write, on tmpfs and with
`GLOMMIO_TEST_POLLIO_ROOTDIR` on the Optane's XFS, where the reads are direct. The fork's lib suite passes, 436 of
436. The workspace run (2026-12-27, europa's tmdb node held) counted 4,039 tests, 4,037 passing: item 506's row failed
on the Optane's XFS as it always does, and `certificate_rotation_binds_identity` failed in its setup and passed alone
([Tests That Fail Under Load](../appendix/flaky-tests.md#runs)).

## Related

- [W43. Latency levels a request names](../future-work/scans/latency-levels.md#glommios-rings-and-queues-read-for-this),
  its reading of glommio's rings
- [X43. Latency levels, priced](../future-work/scans/latency-levels-priced.md#leg-1-the-cpu-a-critical-get-by-its-queue-and-its-ring),
  leg 1, which priced the ring
- [F174. A shard's loop and its tasks by level](latency-levels-in-the-shard.md), whose Critical queue is marked
- [F176. Each SQE's I/O priority by level](latency-levels-io-priority.md), whose queue attribute this one mirrors
- [F179. The object store's executors by level](latency-levels-in-the-object-store.md), whose Critical queue is marked
- [O253](../appendix/optimizations.md#o253-a-critical-request-waits-for-the-busy-queues-poll-at-each-wake), a Critical
  request's two other waits
