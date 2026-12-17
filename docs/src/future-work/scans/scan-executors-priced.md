# X42. Scan work on executors of its own, priced

**Reported** (run 2026-11-18). This is the record of spike [X42](spikes.md#x42-scan-work-on-executors-of-its-own-priced):
how much of a scan's cpu on its node's table shards a scan executor could take off them, which
[Q37](contract.md#q37-asked-again-scan-work-stays-on-the-shards-2026-11-18) asked again after M25 as the plan placed it.
It was taken up as a feature, scan work on executors of its own, and became a spike at its second step, when the
measurement it began with answered the question.

**The verdict: measured, not taken.** A scan page's task, the part of a scan an executor of its own could run, is 8 to
11% of what a resident scan costs its shards' threads and 3 to 5% of what an archived one does, in process on europa.
The rest stays on the shards whatever runs the task: the loop's encode steps of resident partitions, about half of a
resident scan's, the walk's merge, about a quarter, and the reactor's reads and the node's relays. No scan executor is
built, a scan's work stays on its table shards, and the two parts that hold it are filed: [O188](../../appendix/optimizations.md#o188-a-resident-partitions-encode-step-costs-its-loop-about-half-a-microsecond)
and [O189](../../appendix/optimizations.md#o189-a-scan-pages-merge-costs-more-a-partition-than-its-work-on-its-rows).

## The question

Q37 asks whether a scan's work stays on the table shards, under its paces, or moves to executors of its own, so a scan
can run at a device's speed without its cpu costing the queries beside it. Every scan the lab ran since M23 was held by
its device's share of busy time or its link's share, never by cpu; one kind was held by neither, a scan of resident rows
with a filter or a projection, which on titan kept every shard 37% busy and moved the cell's read p99 3.19 times
([the sweep](link-pace.md#the-sweep)).

**What was to be moved**, decided with the user on 2026-11-18 when the work was planned: a page's task, which asks its
shard's loop for each tablet's walk and then validates, filters, projects and encodes the rows the walk hands it, or
folds them into an aggregate's partial. Everything it holds crosses threads, and the functions it calls take owned bytes
([W5](tablet-reader.md#5-fold-filter-project-and-encode-in-the-scan-queue)). The walk itself, its reads, merge and folds
and the loop's copies of resident partitions, would stay where the rows are.

**What would change the design**, written into the plan before the measurement ran: if a page's task was under a fifth
of a scan's cpu on its shards on every way of reading a table, the build stopped there and the choice went to the user.
It was, and the user chose on 2026-11-18 to settle Q37 on it rather than build the executors and measure them on the lab.
The plan's estimate had been about 60%, from the sweep's figures: the loop's steps took 1.35 µs a row of the 3.35 the
shards spent above the control, and the rest was taken to be the task's. It was not, which this measurement found.

## How it is run

[F157](../../features/scan-cpu-by-part.md) counts a page's parts by their own cpu: its loop steps by F130's clock, and
its merge, its wave readers and its task each across their polls alone, so a wait is never counted as work. The
measurement (`shoal/tests/scan_cpu.rs`, `where_a_scans_cpu_lands`, ignored) reads them beside every thread's own time on
its cpu from `/proc/self/task/*/schedstat`, which says what the counted parts leave out.

- A standalone node in process on europa (Ryzen 9 7945HX), two shards, the test pinned to cpus 12 to 15, release, its
  storage on the Optane's XFS (`/optane/f157`), every scan setting its default, the tmdb node running beside it.
- 200,000 items of about a kibibyte, each its own partition, read four ways: every row handed out, a filter keeping one
  kind in a hundred, each row's title alone, and a sum of every row's kind.
- Resident, the node at 2 GiB with room for every row; archived, after a restart at a memory that evicts what it archived.
- Each way three runs, the median by wall time, and that run's figures.

## The figures

Each part's own cpu a row, every shard's summed, beside everything the shards' threads spent on their cpus:

| State | Way | Seconds | Rows a second | Loop steps | Merge and readers | Task | Shards' threads | Task's share |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| resident | rows | 0.229 | 873,620 | 549 ns | 386 ns | 169 ns | 1,599 ns | 11% |
| resident | filtered, one kind in a hundred | 0.176 | 1,135,576 | 520 ns | 373 ns | 98 ns | 1,190 ns | 8% |
| resident | projected to its title | 0.180 | 1,114,100 | 527 ns | 382 ns | 150 ns | 1,325 ns | 11% |
| resident | a sum of every row's kind | 0.177 | 1,132,944 | 518 ns | 370 ns | 93 ns | 1,177 ns | 8% |
| archived | rows | 5.173 | 38,664 | 24 ns | 1,296 ns | 230 ns | 4,905 ns | 5% |
| archived | filtered, one kind in a hundred | 5.080 | 39,374 | 23 ns | 1,247 ns | 122 ns | 4,325 ns | 3% |
| archived | projected to its title | 5.132 | 38,971 | 24 ns | 1,272 ns | 188 ns | 4,579 ns | 4% |
| archived | a sum of every row's kind | 5.034 | 39,732 | 23 ns | 1,244 ns | 109 ns | 4,298 ns | 3% |

Two runs before this one, the first without the threads' column, gave the parts within a tenth of these. The client's
runtime spent 4 to 50 ms a run, the most where every row was handed out.

## What it says

- **A page's task is a tenth of a resident scan's cost to its shards, and a twentieth of an archived one's.** Moving it
  to an executor of its own would take that much off the shards, for a cpu thread a node gives up and a wake across
  cores each way a tablet ([X41](answer-hop-priced.md) priced a page's hop at about 1.07 times its cpu).
- **Its work on a row is light**: validation, a filter and a projection about 100 ns, and encoding a kept row into a
  chunk about 70 more. Even the filtered scan that moved titan's cell 3.19 times spent 8% of its shards' time there.
- **A resident scan's cost is the loop's encode steps**, about half of it at 520 to 550 ns a row, every partition copied
  off the loop as its archived form: a table of one row a partition pays for each row what a large partition pays once.
  They are the loop's, so no executor of its own can take them ([O188](../../appendix/optimizations.md#o188-a-resident-partitions-encode-step-costs-its-loop-about-half-a-microsecond)).
- **The merge is the next**, 370 to 390 ns a resident row and about 1,250 an archived one with its readers, more than
  the task's work on the same rows: its draws, the encode step's round trip and its bookkeeping, a partition at a time
  ([O189](../../appendix/optimizations.md#o189-a-scan-pages-merge-costs-more-a-partition-than-its-work-on-its-rows)).
  Moving it would mean a scan executor with archives of its own, which the plan set aside unless the walk was shown to
  bind; it is a quarter of a resident scan's cost, and the loop's half would stay.
- **An archived scan's shards spend most of their time outside every counted part**, about 3,350 ns a row: the reactor
  issuing and reaping the reads, and its wakes while the device's share paces the page, 10% of each shard over five
  seconds. A scan paced by its device is cheap to its shards however its rows are read.

## Limitations

- **In process, on europa**, two shards. Titan's shards spent about 2.8 times what europa's did a row on a filtered
  resident scan (3.35 µs above its control in [the sweep](link-pace.md#the-sweep), against 1.19 here), and the parts'
  shares are taken to be alike there. The lab's legs, planned beside the executors, were not run.
- **One table**: rows of about a kibibyte, a partition each. A table of many rows a partition pays the loop's and the
  merge's cost a partition rather than a row, so its task's share is larger; a row of many fields costs its task more to
  validate. Neither was measured.
- **Read by the thread's clock.** Each part's own cpu was its thread's cpu clock at both ends of each poll, two system
  calls a poll, which were themselves 4 to 5% of a scan's shard ([O212](../../appendix/optimizations.md#o212-a-scan-pages-every-poll-reads-its-threads-cpu-clock-by-syscall-twice)). Since O212 a node counts
  each poll's wall instead, and `SHOAL_EXACT_POLL_CPU=1` has `where_a_scans_cpu_lands` read them as these figures were.
- **The node's own threads**: the shards are the threads glommio names `unnamed-` in the test's process. What the
  client's runtime spent is apart from them; what the kernel spent on their behalf in its own threads is in neither.

## Found on the way

- [O188](../../appendix/optimizations.md#o188-a-resident-partitions-encode-step-costs-its-loop-about-half-a-microsecond):
  a resident partition's encode step costs its loop about half a microsecond on europa, half of a resident scan's cost
  to its shards. **Applied** (2026-12-04): the step was mostly its allocator and a serializer built a row, not its
  lookup. Each partition is now written into a buffer reserved at its size through one serializer a step, and a loaded
  unsorted row is held to a filtered or projected page's spec on the loop; a filtered scan of kibibyte rows costs its
  shard 0.62 to 0.68 times what it did, and on titan the cell's read p99 beside one fell from 2,337 µs to 1,116.
- [O189](../../appendix/optimizations.md#o189-a-scan-pages-merge-costs-more-a-partition-than-its-work-on-its-rows): a scan
  page's merge costs more a partition than its task's work on the partition's rows. **Applied** (2026-12-05): the merge's
  cost was its partitions', not a walk's, most of it moving each partition's capture, entry and read state by value
  across awaits and stepping the archive map's cursor for an entry it then threw away. A partition's fit is judged by
  reference, a held answer taken as it stands, a lone record handed out with no vector, and the map's view stepped
  with no await while its page is held; a resident merge costs 0.66 to 0.67 times what it did, and its shard 0.87 to
  0.89. An archived scan's cost is its reads, filed as
  [O211](../../appendix/optimizations.md#o211-a-walk-of-archived-one-row-partitions-reads-a-run-a-merge-job-a-tablet-at-a-time).
- `a_captures_parts_are_timed_where_they_end`, a row of F130's whose wall-clock premise failed once beside a build,
  changed ([Tests That Fail Under Load](../../appendix/flaky-tests.md#left-the-page)).

## Related

- [X42 on the spikes page](spikes.md#x42-scan-work-on-executors-of-its-own-priced), and Q37's record on
  [the contract](contract.md#q37-asked-again-scan-work-stays-on-the-shards-2026-11-18).
- [F157](../../features/scan-cpu-by-part.md), the figures it was read by.
- [W7's cpu](isolation.md#cpu), [W5](tablet-reader.md#5-fold-filter-project-and-encode-in-the-scan-queue), and the
  object store's [X9](../../object-storage/table-latency.md), which moved object work to executors of its own.
- [Scan work on executors of its own](whats-left-todo.md#scan-work-on-executors-of-its-own), the plan.
