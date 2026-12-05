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

[The predictions](predictions.md) were written before anything ran in release. The raw runs, the profiles and the
scripts' logs are in `../shoal-benchmarks/shoal-spike-scan/results/o189/`.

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
