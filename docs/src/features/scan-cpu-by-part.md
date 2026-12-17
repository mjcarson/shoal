# F157. A scan's cpu by its part

## Context

[Q37](../future-work/scans/contract.md#questions-to-answer) asked whether a scan's work stays on its node's table
shards or moves to executors of its own, and the scans plan asked it again after M25. The work was taken up on
2026-11-18 to build executors of its own for a scan page's task, which validates, filters, projects and encodes the
rows its walk hands it ([Scan work on executors of its own](../future-work/scans/whats-left-todo.md#scan-work-on-executors-of-its-own)).
Its plan measured first, since nothing said how much of a scan's cost to its shards that task was.

[F130](loop-steps-by-kind.md) had counted a page's two loop steps, its capture and its encode steps, each by its own
cpu. A page's merge, its wave readers and a scan page's task ran in the scan queue between yields and were not timed
at all, a todo F130 left ([the scan queue's steps timed](../appendix/todos.md#the-scan-queues-steps-timed)): a clock
across a unit of their work would count its awaits on reads, credit and encode steps as its own. So the first step was
a clock that counts a future's own cpu without its waits, and the second was the measurement read by it,
[X42](../future-work/scans/scan-executors-priced.md). It found the task a tenth of a resident scan's cost to its shards
and a twentieth of an archived one's, and the user settled Q37 on it: no scan executor is built. This page is the
clock and the figures it gives.

## What it does

**A future's own cpu is read across each of its polls alone**
(`shoal-core/src/server/step_clock.rs`). `PolledCpu` wraps a future and sums ~~its thread's own cpu
(`CLOCK_THREAD_CPUTIME_ID`) from the start to the end of every poll~~ its own cpu over every poll, saying the sum beside
its output; `CountedCpu` hands each poll's cpu to a count as it goes, so a future dropped before its end, as a page's
wave reader is when its page ends, has its polls counted. Between two polls nothing is read, so neither its waits nor
the tasks its executor ran meanwhile are its own.

**Since [O212](../appendix/optimizations.md#o212-a-scan-pages-every-poll-reads-its-threads-cpu-clock-by-syscall-twice) (2026-12-17) a page's part counts each poll's wall as its own cpu** and reads no thread clock
(`PollClock::Wall`). The thread's `CLOCK_THREAD_CPUTIME_ID` at both ends of a poll (`PollClock::Thread`), which is what
this page built, is read only where a test asks for it: `faults::exact_poll_cpu(true)`, or `SHOAL_EXACT_POLL_CPU=1` for
the measurements in `shoal/tests/scan_cpu.rs`. A page's merge, its wave readers and its task take the clock as they are
made (`PollClock::of_pages`).

**Every walk page's and scan page's parts off the loop are counted with it**, each class's figures beside F130's
loop steps:

| Figure | What it sums | Where it is counted |
| --- | --- | --- |
| `merge_cpu_ns` | A page's merge (`PendingWalk::finish`, its folds and the reads it makes alone) and its wave readers, whose cpu its end carries (`WalkRows::reader_holds`, ~~`reader_cpu_ns`~~) | The page's shard's loop, when its reads land (`ServerMsg::Walked`'s `holds`, ~~`cpu_ns`~~), a driver's and a scan's apart |
| `task_cpu_ns` | A client's scan page's task: each tablet's walk asked and waited for, its rows validated, held to the filter, projected and encoded, or folded into an aggregate | The page's shard's loop, when its task ends (`Scanned::holds`, ~~`Scanned::cpu_ns`~~), the scan class's alone |
| `polls` | Since [Resolved #375](../appendix/resolved/page-hold-was-a-shared-cpu.md): each part's polls (`merges`, `readers`, `tasks`) past 100 µs, 1 ms and 10 ms by the wall, and the longest. `PolledCpu` and `CountedCpu` hand out a `PollHolds`, each poll's wall read where its cpu always was. Since [O189](../appendix/optimizations.md#o189-a-scan-pages-merge-costs-more-a-partition-than-its-work-on-its-rows), each part's every poll (`polls`) and its own cpu (`cpu_ns`) too, so the merge's and its readers' cpu, which `merge_cpu_ns` sums, are read apart, and a part's polls a partition say what its per-poll costs come to | Where its part's cpu is |

Both reach a node's figures in `NodeStats::scans`, summed over its shards, and read as zero from a build before this
one. The measurement that read them, `where_a_scans_cpu_lands`, reads every thread's time on its cpu beside them, which
says what the counted parts leave out.

## Design choices

- **A poll is the unit**, since it is the only span in which a task holds its thread and nothing else does. A unit of
  the scan queue's work is a poll between yields, and an await ends one.
- **The cpu is read inside the wall and clamped to it**, and a poll whose thread's cpu cannot be read counts its wall,
  as F130's step clock does, so a poll is never taken for less than it may have held.
- **Sums, not steps.** Each page carries one figure a part back to its loop, so nothing is counted a poll on the loop,
  and a page's figure is added whatever the page came to, a refusal or a given-up page too.
- **The readers' cpu counted at every poll**, since a wave's reader is dropped with its page and a sum said at its end
  would be lost with it.
- **Each poll's wall as its own cpu, since O212.** The thread's clock is a system call on Linux (about 470 ns on
  europa's 7.0 kernel, where the monotonic clock is 34), and two a poll came to 4 to 5% of a scan's shard, since an
  archived walk's readers poll 7.6 times and its merge 4. A shard's thread is pinned, so a poll's wall is its own cpu
  but for what the kernel took from it inside the poll: a switch out, or a wait it blocked in. An interrupt's time is
  the thread's own cpu either way on a kernel without irq time accounting, as europa's and the lab's are. Nothing a node
  decides reads these sums, only its figures, so the user chose the wall and the thread's clock on a test's ask.

## Alternatives rejected

- **Scan executors, as planned.** A page's task on an executor of its own, its walks still asked of its shard's loop
  across threads, built as an opt-in (`resources.scan_cpus`) and measured on the lab. X42 found the task 3 to 11% of a
  scan's cost to its shards, so it would have taken that much off them for a cpu thread a node gives up and a wake
  across cores each way a tablet; the user settled Q37 on the measurement instead
  ([the decision](../future-work/scans/contract.md#q37-asked-again-scan-work-stays-on-the-shards-2026-11-18)).
- **A clock around each unit of the scan queue's work restarted at its awaits**, as the todo sketched in
  `Steps::take`. It would touch every await of the merge; a wrapper of the future touches none of them.
- **The thread's whole cpu read at a page's start and end.** A page's task shares its thread with every other task of
  its shard, so it would count theirs.
- **`getrusage(RUSAGE_THREAD)`.** Microsecond resolution, and a system call as the cpu clock is.
- **The thread's task clock read from a mapped perf event** ([O212](../appendix/optimizations.md#o212-a-scan-pages-every-poll-reads-its-threads-cpu-clock-by-syscall-twice)), which user space reads with no system call.
  Europa's `perf_event_paranoid` is 4, which refuses every perf event to an unprivileged process, and the lab's nodes
  run as the unprivileged `shoal`, so it would fall back to the system call everywhere. Only a hardware counter is
  read from the mapped page with no system call besides, and it counts cycles, not time.
- **The thread's clock read only on a poll whose wall passed a bound**, as O212 first sketched it. A poll's length is
  known only at its end, so its start's read is taken on every poll or on none: at best one system call a poll.

## Limitations

- ~~**Two system calls a poll**, 0.45 µs on europa and 0.62 µs on a Zen1 host for each read (F130's figures). A poll of a
  scan's work is a step of 64 KiB or the part of one before an await, so the reads are a few parts in a thousand of
  what they time; a page whose merge awaits a read for every partition pays them a partition.~~ They were 4 to 5% of a
  scan's shard by O189's profile, and since [O212](../appendix/optimizations.md#o212-a-scan-pages-every-poll-reads-its-threads-cpu-clock-by-syscall-twice) a node reads none.
- **An upper bound, since O212.** Each poll's wall counts what the kernel took from its thread inside the poll, a
  preemption (an io_uring worker on the shard's cpu, [O147](../appendix/optimizations.md#o147-each-shards-io_uring-workers-run-on-the-shards-own-cpu))
  or a wait it blocked in, as the part's own cpu. A measurement that judges a part's own cpu apart from them asks for the
  thread's clock.
- **Totals, not steps.** A long poll is not counted as a step past W7's 100 µs, which the step clause would judge; the
  todo keeps that part ([the scan queue's steps timed](../appendix/todos.md#the-scan-queues-steps-timed)). ~~Nor is its
  length.~~ Since [Resolved #375](../appendix/resolved/page-hold-was-a-shared-cpu.md) each part's polls past each bound
  by the wall are counted with the longest, which found
  [item 471](../appendix/known-issues.md#471-a-pages-merge-polls-hold-their-shard-past-100-µs-about-forty-times-a-64-mib-page).
- **What it leaves out**: the relays' and the writers' work on a page's frames, the loop's handling of its messages,
  and the reactor's issuing and reaping of its reads. X42 read those as a shard's threads' time on their cpus less the
  counted parts: about 500 ns a resident row and 3,350 an archived one on europa.

## Invariants to uphold

- **A future's cpu is read only inside its polls.** A clock held across an await counts the wait as work.
- **A page's parts are counted on its own shard's loop**, from what its end carries, so a shard's figures are its own
  work and a node's are their sum.
- **A counted future hands each poll's cpu over as the poll ends**, never at its end alone, so dropping it loses none.
- **A page's part reads no thread clock unless a test asked** (O212). A test that judges a part's own cpu below its wall
  arms `faults::exact_poll_cpu`, which is process wide, so it keeps its binary or a serial lock. A step whose cpu teaches
  a bound or is judged, F130's, keeps the thread's clock.

## Performance

What the figures found is [X42's record](../future-work/scans/scan-executors-priced.md#the-figures). In process on
europa, two shards (on cpus 16 and 1, beside europa's tmdb node, which no `taskset` moves:
[Resolved #472](../appendix/resolved/timings-placed-off-pinned-cores.md); the figures stand as europa's), 200,000 rows of a kibibyte read four ways, a row each:

| State | Loop steps | Merge and readers | Task | Shards' threads | Task's share |
| --- | ---: | ---: | ---: | ---: | ---: |
| resident, every row | 549 ns | 386 ns | 169 ns | 1,599 ns | 11% |
| resident, filtered | 520 ns | 373 ns | 98 ns | 1,190 ns | 8% |
| archived, every row | 24 ns | 1,296 ns | 230 ns | 4,905 ns | 5% |
| archived, filtered | 23 ns | 1,247 ns | 122 ns | 4,325 ns | 3% |

~~The clock's own cost was not measured apart~~: no figure a query or an object operation counts was changed, and
neither a get's nor a write's path reads it. **The clock's own cost was measured by
[O212](../appendix/optimizations.md#o212-a-scan-pages-every-poll-reads-its-threads-cpu-clock-by-syscall-twice)**
(2026-12-17), which took it out of a node's page parts: in process on europa (`what_a_merge_costs`, one shard, mimalloc,
eight rounds), the shard thread's cpu an archived kibibyte row fell from 2,367 ns to 2,220, and every way of the harness
fell 6 to 22%, disjoint. The figures above were read by the thread's clock, as `SHOAL_EXACT_POLL_CPU=1` reads them
still ([the record](../../../shoal-spike-scan/results/o212/README.md)).

## Tests

| Test | What breaks if the feature is reverted |
| --- | --- |
| `shoal-core` `step_clock::tests::a_futures_own_cpu_leaves_out_its_waits_and_other_tasks` | A future's own cpu counting its timer's wait or another task's 10 ms, or a counted future dropped at its wait losing its first poll's cpu |
| `shoal-proto` `stats::tests::a_pages_own_cpu_is_its_shards_summed` | A node's merge and task cpu not summed over its shards, a driver's task counted, or a build before it read as anything but zero |
| `shoal/tests/scans.rs` `a_scans_pages_count_their_merges_and_tasks_own_cpu` | A client's scan of every film and one whose filter keeps none counting no merge or task cpu, or counting a driver's |
| `shoal/tests/scan_cpu.rs` `where_a_scans_cpu_lands` (ignored) | The measurement X42 was read from: each part's cpu a row beside the shards' threads', resident and archived, four ways |
| `shoal-proto` `stats::tests::a_pages_long_polls_are_counted_by_the_wall` | A future's polls not counted past each bound by the wall, its longest lost, the parts summed together across shards, or a build before them read as anything but none ([Resolved #375](../appendix/resolved/page-hold-was-a-shared-cpu.md)) |
| `shoal/tests/scan_encodes.rs` `a_pages_long_polls_off_its_loop_are_counted` | A page's merge or reader poll held past 100 µs, on its cpu or off it, not counted in its part, or a driver's counted as a scan's (Resolved #375) |
| `shoal-core` `step_clock::tests::a_polls_wall_counts_what_its_thread_slept` | A poll read by its wall not counting its wall as its own cpu, or one read by the thread's clock counting what its thread slept inside it (O212) |
| `shoal/tests/scan_encodes.rs` `a_pages_polls_are_counted_by_their_wall_unless_asked` | A page's merge or reader poll held 2 ms off its cpu not counted whole as its part's cpu by default, or counted so once a test asks for the thread's clock (O212) |

## Related

- [X42](../future-work/scans/scan-executors-priced.md), the measurement, and
  [Q37's record](../future-work/scans/contract.md#q37-asked-again-scan-work-stays-on-the-shards-2026-11-18).
- [F130](loop-steps-by-kind.md), which counts the loop's steps by their own cpu.
- [O188](../appendix/optimizations.md#o188-a-resident-partitions-encode-step-costs-its-loop-about-half-a-microsecond)
  and [O189](../appendix/optimizations.md#o189-a-scan-pages-merge-costs-more-a-partition-than-its-work-on-its-rows),
  the two parts that hold a scan's cost to its shards.
- [W7's cpu](../future-work/scans/isolation.md#cpu).
