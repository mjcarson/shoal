# O189: a scan page's merge, by what it does

## What was measured

[O189](../../../docs/src/appendix/optimizations.md#o189-a-scan-pages-merge-costs-more-a-partition-than-its-work-on-its-rows)
was found by [X42](../../../docs/src/future-work/scans/scan-executors-priced.md). A scan page's merge,
`PendingWalk::finish` with its wave readers, cost its shard more cpu a partition than the page's task spent on the
partition's rows, resident and still more archived. As decided with the user on 2026-12-05, it was taken up as
[O188](../o188/README.md) was:

- side A, the tree with the harness, was measured and profiled first, user and kernel cycles both;
- the sides' designs were taken to the user before any was built;
- the sides were measured in process on europa only.

[The predictions](predictions.md) were written before anything ran in release. The raw runs and the profiles are in
`../shoal-benchmarks/shoal-spike-scan/results/o189/`, each profile xz-compressed (`xz -dk` before `perf script` reads it).

**The harness.** `what_a_merge_costs` (`shoal/tests/scan_cpu.rs`, ignored).

- **The tables.** One shard, unsorted items, each its own partition:
  - 64 B and a kibibyte at 200,000 rows, about 49 to a tablet's walk;
  - a kibibyte at 50,000 rows, about 12 to a walk.

  A scan walks each of its 4,096 tablets as a walk of its own, so the two densities fit the merge's cpu as a cost a
  walk plus a cost a partition.
- **The states.** Resident at 2 GiB, then archived by O175's sequence: a start that compacts, a start at the least
  memory, and `until_archived`.
- **The ways.** In rows, filtered to one kind in a hundred, projected to the title, and summed.
- **What each run records**, three runs a way, a JSON line each:
  - walks, partitions, archive reads, the map's reads and cached pages;
  - the merges', the readers' and the tasks' polls and own cpu, each part apart (`PollFigures::polls` and `cpu_ns`,
    new with O189);
  - the captures and the encode steps;
  - the shard thread's cpu, runs, and user and system time;
  - the client's cpu, the device's waits, and the run's start and end on the monotonic clock.

**Where.** Europa (Ryzen 9 7945HX), in release, built as one codegen unit (`CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1`):

- the shard on cpu 8 (`SHOAL_O189_EXCLUDE_CORES=0,...,7`) and the client on cpus 12 to 14;
- storage on the Optane, an Intel 900P (`SSDPED1D280GA`) under XFS, its queue unpolled (`io_poll` 0) with no
  scheduler;
- the tmdb node stopped, and reef.service never touched;
- governor `powersave`, as O188's runs had it.

## Side A

**How.** Side A is `865b1d26`, the tree with the harness, built as one codegen unit. One release run of the harness
was taken on each allocator (`a-runs.sh`), with no perf, and turned into tables by `a-report.py`
([every table](a-report.md)). A way's figure is the median of its three runs by wall time. Then one more run on each
allocator under perf (`perf.sh`, a build with frame pointers and line tables), split by `perf-groups.py`:
[mimalloc](profile-mimalloc.md) and [the system's malloc](profile-system.md). Under perf the figures run higher;
the profile's shares are what it is for.

**Each part's own cpu a row, in rows** (ns; mimalloc, the system's malloc in brackets):

| State | Items | Rows | Merges | Wave readers | Tasks | Loop steps | Shard thread | Its kernel | Client | Seconds |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| resident | 1 KiB | 200,000 | 418 (429) | 0 | 144 (173) | 411 (409) | 1,348 (1,399) | 300 (250) | 263 (255) | 0.292 |
| resident | 64 B | 200,000 | 379 (396) | 0 | 86 (109) | 306 (304) | 992 (1,035) | 100 (150) | 89 (114) | 0.211 |
| resident | 1 KiB | 50,000 | 548 (560) | 0 | 230 (268) | 462 (455) | 1,942 (1,996) | 400 (400) | 334 (317) | 0.104 |
| archived | 1 KiB | 200,000 | 858 (889) | 686 (730) | 192 (205) | 13 (13) | 5,012 (5,114) | 2,650 (2,600) | 403 (379) | 7.899 |
| archived | 64 B | 200,000 | 576 (605) | 158 (168) | 89 (105) | 11 (12) | 2,028 (2,076) | 800 (700) | 183 (219) | 2.140 |
| archived | 1 KiB | 50,000 | 957 (988) | 639 (663) | 374 (299) | 37 (40) | 6,760 (6,730) | 3,200 (3,200) | 436 (383) | 2.301 |

The kernel's time is `stat`'s, ten milliseconds a tick, so a resident run's is a few ticks.

**Polls, walks and reads** (mimalloc, in rows):

- **A walk holds about 46 to 49 partitions at 200,000 rows and 12 at 50,000.** A scan walks each tablet once.
- **The merge polls about twice a walk resident**, about 9.2 µs of its own cpu a poll. Archived it polls about four
  times a walk at a kibibyte, and its readers 7.6 times.
- **The resident rows have archived copies.** Every resident run took 5,300 to 10,000 map pages from the scans'
  cache and read 67 to 94 from the device, so a resident walk steps the archive map under its keys.
- **An archived kibibyte table's walk issues 19 device reads for its 48 records.** That is one a merge job that wrote
  the tablet: a job writes its partitions in key order, and a tablet is the top twelve bits of its keys, so a
  tablet's records lie together within each job's stretch and apart between jobs. The 64 B table's walk issues 4,
  its rows written by fewer jobs.
- **When archived, the shard thread is put on its cpu 2.6 times a walk at a kibibyte**, so it parks and wakes for its
  reads.
- **Every way validated a kibibyte row's bytes once**, resident or archived: the page's look keeps what it validated
  (O173).

**A walk and a partition.** The kibibyte items' two densities fit the merge's cpu as a cost a walk plus a cost a
partition:

| State | Way | A walk, ns | A partition, ns | A walk's share at 200,000 rows |
| --- | --- | ---: | ---: | ---: |
| resident | rows | 2,123 | 371 | 11% |
| resident | filtered | 2,096 | 352 | 11% |
| archived | rows | 852 | 1,526 | 1% |

A walk's fixed cost is a tenth of the resident merge, and nothing of the archived one. The merge's cost is its
partitions'.

### Side A's profile

**Resident, a kibibyte, 200,000 rows** (mimalloc). The merge was 35% of the shard's cycles, the encode steps 19%,
the captures 17%, the tasks 6%. The merge's own cycles split as follows:

| What it was doing | Share |
| --- | ---: |
| `finish`'s own code | 47% |
| the archive map's cursor under resident keys | 32% |
| the allocator | 9% |
| handing out (`whole`, `Vec::remove`, the pushes) | 6% |
| copies (`memmove`) | 4% |
| F157's clock | under 1% |

- **`finish`'s own code is moves.** By source line, its hottest are where it pops a resident capture, takes an
  archived entry apart (`Ahead`'s `ChainEntry` and its `ReadState`, which holds a `Result<RecordBytes, ServerError>`),
  passes `captured`, `chain` and `state` by value into `judge` and back out of `Split::Whole`, and takes
  `encode_in_steps`'s answer apart. `judge` itself was 2.9% of the shard, and `encode_in_steps` 2.2%, though an
  unsorted table's partition is never cut, and a walk took 1.05 encode steps, so an earlier step's answer was held
  for nearly every partition.
- **The map's cursor is stepped for an entry the merge throws away.** A planned partition's encode step answers with
  a fresh lookup of its chain, so the entry the page's view popped for the key is dropped unread. The cursor is
  async at every layer (`PageReads::head`, `ArchivedWalk::next_with`, `Scan::next_with`, `MergeCursor`, `Source`),
  though its pages were in the scans' cache.
- **The kernel.** It was 2.1 G of the shard's 13.4 G cycles. The largest share was `clock_gettime`'s thread-cpu
  syscalls: F130's step clocks and F157's poll clocks together were about 4% of the shard.

**Archived, a kibibyte, 200,000 rows** (mimalloc):

| Part | User, G | Kernel, G | Share of the shard |
| --- | ---: | ---: | ---: |
| the reactor | 5.8 | 23.9 | 55% |
| the wave readers | 6.2 | 3.6 | 18% |
| the merge | 7.9 | 0.5 | 15% |
| other | 1.9 | 2.5 | 8% |
| the tasks | 1.4 | 0.0 | 3% |

- **The reactor's kernel cycles** were io_uring's submission of each read (34% of the shard thread's kernel
  cycles), its completions and wakes (15%), `io_uring_enter` itself (8%) and interrupts (6%): the cost of a read,
  paid 19 times a walk.
- **The merge's cycles.** Its own code was 44% of them, the allocator 18% and the map's cursor 18%. The archived
  partition's fold and its rkyv validation were under 3%.
- **The readers' cycles.** Their own code was 27% of them, the device's pace and places 24%, the clock 12.5% and
  the allocator 12%. The gxhash of each record's checksum was 5%.
- **F157's clocks** were about 5% of the archived shard: two thread-cpu syscalls a poll, at 7.6 reader polls and 4
  merge polls a walk.

**The predictions against side A** (mimalloc):

- **Held:**
  - 1: the resident merge at 418 ns, within 390 to 450.
  - 2: 64 B at 0.91 of a kibibyte.
  - 4: the resident runs read the map.
  - 5: the map's cursor at 32% and `finish`'s own at 47%, the clock under 10%.
  - 6: two merge polls a walk.
  - 8: the archived shard thread at 5,012 ns, its kernel 53%.
  - 10: the allocators within a tenth.
- **Missed:**
  - 3: a walk costs 2.1 µs, not 3 to 8, and a partition 371 ns, not 250 to 350. At 50,000 rows the merge costs 1.31
    times a row, not 1.5 to 2.2.
  - 7: the archived merge and readers at 1,544 ns, above 900 to 1,400. The readers were 44%, at the range's edge.
  - 9: every way validated a row once, not twice, and validation was under 3% of the merge.

## The checkpoint

The user chose on 2026-12-05, on side A's figures, to build and measure two sides, every answer the same on both:

- **Side B: fewer moves and allocations.**
  - `judge`'s decision is made by reference (`page_fit`), and only a partition it cuts is moved into `split`.
  - An earlier step's answer that needs no fold is taken as it stands (`held_capture`), with no `encode_in_steps`
    future made for it.
  - A partition of one record is handed out with no vector of its pieces (`Handed`).
  - An archived record a run read, of a partition of one record, is folded where it lies (`fold_piece`), with no
    chain read or vectors made for it.
  - The page's partitions and its held answers are reserved at once, and the named keys are no longer cloned a
    partition.
- **Side C: B, and the map's cursor stepped with no await** while its next entry lies in a page it holds, awaiting
  only where it must read a map page.

**The archived scan's reads were not built**, as the user chose: about 0.4 device reads a row, each costing the
shard several microseconds, most of it the kernel's. A walk that read several small tablets' records together would
read one run a merge job for all of them. It changes what a walk is, a tablet's walk with its copy checks, so it is
filed as an optimization of its own.

## In process

**How.** `what_a_merge_costs` on each side (A `865b1d26`, B `cf75db4e`, C `8b59b73d`), each built as one codegen unit
in a worktree of its own (`build-cgu1.sh`). Four rounds a side in the order A B C C B A B C A A C B
(`inproc-cgu1.sh`), each round on the system's allocator and on mimalloc in turn, their order alternating by round, the
data directory wiped before each run, the tmdb node stopped. A round's figure is the median of its three runs, and a
side's the median over its rounds, `[least, greatest]`; `inproc-report.py` set the sides beside each other
([every table](inproc-cgu1-report.md)). Every run handed out what its way keeps.

**A page's merge and its wave readers, ns a row** (mimalloc; the system's malloc's ratios in brackets):

| State | Items | Rows | Way | A | B | C | B/A | C/A |
| --- | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| resident | 1 KiB | 200,000 | rows | 437 | 331 | 295 | **0.757** (0.738) | **0.674** (0.660) |
| resident | 1 KiB | 200,000 | filtered | 404 | 320 | 284 | 0.790 (0.794) | 0.703 (0.701) |
| resident | 64 B | 200,000 | rows | 390 | 290 | 264 | 0.746 (0.719) | 0.677 (0.647) |
| resident | 1 KiB | 50,000 | rows | 545 | 452 | 425 | 0.830 (0.795) | 0.781 (0.742) |
| archived | 1 KiB | 200,000 | rows | 1,711 | 1,508 | 1,475 | **0.881** (0.915) | **0.862** (0.874) |
| archived | 1 KiB | 200,000 | filtered | 1,700 | 1,475 | 1,432 | 0.867 (0.897) | 0.843 (0.858) |
| archived | 64 B | 200,000 | rows | 767 | 675 | 608 | 0.879 (0.830) | 0.792 (0.775) |
| archived | 1 KiB | 50,000 | rows | 1,679 | 1,617 | 1,584 | 0.963 (0.914) | 0.943 (0.906) |

Every ratio in this table is disjoint from A's, on both allocators. The archived merge
alone, without its readers, fell further: C 0.758 of A's at a kibibyte and 0.729 at 64 B, while the wave readers stayed
within their ranges on every side. The merge polled the same on every side, twice a resident walk.

**The shard thread's cpu, ns a row, and the wall time** (mimalloc; C against A, the system's malloc in brackets):

| State | Items | Rows | Way | Shard, A | Shard, C | C/A | Wall, C/A |
| --- | ---: | ---: | --- | ---: | ---: | ---: | ---: |
| resident | 1 KiB | 200,000 | rows | 1,456 | 1,270 | **0.872** (0.887) | 0.877 (0.892) |
| resident | 1 KiB | 200,000 | filtered | 807 | 673 | 0.833 (0.835) | 0.834 (0.839) |
| resident | 64 B | 200,000 | rows | 1,049 | 916 | 0.874 (0.861) | 0.881 (0.870) |
| resident | 1 KiB | 50,000 | rows | 2,003 | 1,872 | 0.935 (0.928) | 0.953 (0.928) |
| archived | 1 KiB | 200,000 | rows | 5,541 | 5,280 | **0.953** (0.956) | 0.981 (0.986) |
| archived | 1 KiB | 200,000 | filtered | 5,045 | 4,722 | 0.936 (0.942) | 0.968 (0.977) |
| archived | 64 B | 200,000 | rows | 2,095 | 1,953 | 0.932 (0.907) | 1.007 (0.998) |
| archived | 1 KiB | 50,000 | rows | 7,054 | 7,023 | 0.996 (0.974) | 1.017 (0.999) |

**What it says.**

- **B takes a quarter off a resident merge, and C a third.** B's moves and allocations cost a resident kibibyte
  partition 106 ns of its merge's 437 on mimalloc, and C's map cursor a further 36. A filtered or summed scan's merge
  falls alike, since the merge does the same for a partition whatever its task keeps. A resident scan's shard spends
  0.83 to 0.87 times what it did, and its wall time falls with it.
- **An archived scan's merge falls by a seventh with its readers, by a quarter without them, and its shard by a
  twentieth.** The readers and the reactor's reads are untouched, and the wall time is held by the device's pace,
  within 0.97 to 1.02 of A's. What the archived scan costs is its reads,
  [O211](../../../docs/src/appendix/optimizations.md#o211-a-walk-of-archived-one-row-partitions-reads-a-run-a-merge-job-a-tablet-at-a-time).
- **At 50,000 rows a walk holds 12 partitions**, so its fixed costs, which neither side touched, weigh four times as
  much a row, and every ratio is nearer one.
- **The allocators agree.** The system's malloc saves a little more resident (0.660 against 0.674), as a heap
  allocation costs it more.

**The rules, as predictions.md set them.**

1. **B and C are both eligible on both allocators.** The merge's cpu a row in rows of kibibyte items at 200,000 rows
   is lower than A's, disjoint, resident and archived.
2. **No way, table or state is slower than A beyond its ranges** on either side or allocator, by its shard's cpu a
   row, its client's cpu a row or its wall time.

## The choice

The user chose on 2026-12-05, on these figures, to **keep C**: B's and C's commits both stay. C's map cursor saves a
resident merge another 0.89 of B's, and costs nothing any figure here shows.
