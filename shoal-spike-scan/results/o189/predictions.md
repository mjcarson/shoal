# O189's sides: a scan page's merge

Written 2026-12-05. Nothing had yet run in release, no side was built, and side A's profile was not yet taken.

## What is being tested

[O189](../../../docs/src/appendix/optimizations.md#o189-a-scan-pages-merge-costs-more-a-partition-than-its-work-on-its-rows)
was found by [X42](../../../docs/src/future-work/scans/scan-executors-priced.md). In process on europa, two shards,
200,000 rows of a kibibyte each its own partition:

- a page's merge with its wave readers cost 370 to 390 ns of the shards' own cpu a resident row;
- it cost about 1,250 ns an archived row;
- that is more than the page's task spent on the same rows (93 to 230 ns);
- an archived scan's shards also spent about 3,350 ns a row outside every counted part.

Since then O188's A/B measured the merge on one shard beside its own figures. On today's code (its side C), mimalloc,
resident, the merge and its readers took 421 ns a kibibyte item in rows and 379 a 64 B one, about 30% of the shard's
cpu. O189 is taken up as O188 was, decided with the user on 2026-12-05:

- **Side A** is the tree with this harness, profiled resident and archived, user and kernel cycles both.
- **The sides** are designed from that profile and brought to the user before any is built, so none is named here.
- **Measured** in process on europa only.

**What the code says before any profile** (read 2026-12-05):

- **A scan walks each of its 4,096 tablets as a walk of its own.** Each walk has its own `PendingWalk`, boxed
  `finish` future, scan-queue task and `PolledCpu`. At 200,000 rows a walk holds about 49 partitions and usually one
  encode step. So X42's figure a partition carries a 49th of a walk's fixed cost and a step's.
- **Per resident partition** the merge does several things:
  - it awaits `PageReads::head`, which steps the archive map's cursor wherever the key has an archived copy;
  - it awaits `judge`, `encode_in_steps` and `steps.take`, even when an earlier step's answer is held;
  - it allocates once (`vec![bytes]` in `whole`) and moves an ~80-byte `Captured` through five containers.
- **Per archived partition**, beyond the resident path:
  - the merge allocates three times and validates the whole record with rkyv in the unsorted fold;
  - the wave's reader takes a gxhash of the record's payload;
  - a walk is one wave: one device read where the tablet's records lie together, and one `PagePace::take`.
- **Each poll of a merge or a reader pays F157's clock**: two `CLOCK_THREAD_CPUTIME_ID` syscalls, about 0.45 µs
  each on europa by `step_clock.rs`'s own note, and two wall reads.
- **A first reading of O188's saved side A profile** (resident, mimalloc, user cycles only):
  - about 30% of the merge stepped the archive map's cursor under resident keys;
  - about 45% was `finish`'s own state machine and its nested async calls;
  - about 10% was moves and allocations.

**What a debug run showed** (3,000 rows a full table, 750 at a quarter, side A):

- Every way handed out what it should.
- Resident, every partition was read from memory, with no map read or cached map page. At 3,000 rows no WAL segment
  had merged, so nothing was archived yet.
- Archived, every partition was read from its archive, one device read a walk.
- **Polls.** The merge polled exactly twice a walk in both states, and the readers about four times a walk when
  archived. When archived the shard thread was put on its cpu about once a walk (its schedstat runs), so it parks and
  wakes once a walk.

## The harness

`what_a_merge_costs` (`shoal/tests/scan_cpu.rs`, ignored).

- **The tables.** One shard, unsorted items, one a partition:
  - 64 B and a kibibyte at 200,000 rows, about 49 to a tablet's walk;
  - a kibibyte at 50,000 rows, about 12 to a walk.

  The two densities fit the merge's cpu as a cost a walk plus a cost a partition.
- **The states.** Resident at 2 GiB, then archived by O175's sequence: a start that compacts, then a start at the
  least memory, `until_archived`.
- **The ways.** In rows, filtered to one kind in a hundred, projected to the title, and summed.
- **What each run records**, three runs a way, a JSON line a run:
  - its walks, partitions, archive reads, and the map's reads and cached pages;
  - the merges', readers' and tasks' polls and own cpu apart (O189's new figures, `PollFigures::polls` and
    `cpu_ns`);
  - the captures and encode steps;
  - the shard thread's cpu, its runs, and its user and system time;
  - the client's cpu, the device's waits, and the run's start and end on the monotonic clock, for the profile.

## Where

**On europa, in release, built as one codegen unit** (`CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1`):

- the shard on cpu 8 (`SHOAL_O189_EXCLUDE_CORES=0,...,7`), the client on cpus 12 to 14, storage on the Optane;
- the tmdb node stopped, and reef.service never touched;
- each run on the system's allocator and on mimalloc.

**Side A's profile** is `perf record -C 8 -e cycles -F 1000 --call-graph fp -k mono`, user and kernel both, from a
build with frame pointers. The sides' A/B is four rounds a side, ABBA-balanced. A round's figure is the median of its
three runs, and a side's is the median over its rounds, `[least, greatest]`.

## The decision rules

The choice between the sides, and neither, is the user's, made on the figures. A side is eligible if both hold:

1. **Its merge cpu is lower.** Its merges' and readers' own cpu a row in rows of kibibyte items at 200,000 rows is
   lower than side A's, the ranges disjoint, in the state its design aims at (`merge-cpu-rows-kib` resident,
   `merge-cpu-archived-kib` archived).
2. **Nothing is slower.** No way, state or table is slower than side A beyond its ranges by its shard thread's cpu a
   row, its client's cpu a row or its wall time.

## Predictions

Side A's figures, on mimalloc unless named:

1. **Resident merge, kibibyte items, 200,000 rows.** Merges and readers 390 to 450 ns a row in rows, and within a
   tenth of that every other way: the merge does the same for a partition whatever the task keeps.
2. **Resident merge, 64 B items.** 0.85 to 0.95 of a kibibyte item's: the merge never touches a row's bytes, but
   moves fewer of them.
3. **A walk and a partition.** At 50,000 kibibyte rows (12 a walk) the merge costs 1.5 to 2.2 times a row what it
   costs at 200,000. The fit puts a walk at 3 to 8 µs of the merge's own cpu and a resident partition at 250 to
   350 ns.
4. **The map.** The resident kibibyte items have archived copies by the time they are scanned: map reads or cached
   map pages above zero in the resident runs. 200,000 kibibyte rows fill several 40 MiB WAL segments, which merge
   into archives while the rows stay resident.
5. **The resident profile.** Stepping the archive map's cursor under resident keys is 20 to 35% of the merge's
   cycles on kibibyte items. `finish`'s own state machine and nested calls are 35 to 50%. F157's clock, its
   `clock_gettime` in user and kernel, is under 10% of the merge.
6. **Resident polls.** The merge polls twice a walk, 0.04 a row at 200,000 rows.
7. **Archived merge, kibibyte items.** Merges and readers 900 to 1,400 ns a row in rows, the readers 30 to 45% of
   that.
8. **Archived shard thread.** 3,000 to 5,000 ns a row in rows. The kernel's share of its cycles is 35 to 60%:
   `io_uring_enter`'s submit and reap, timer and wake handling, and the clock's syscalls. It is put on its cpu at
   least once a walk.
9. **Archived validation.** Validated bytes about twice a record's a row in rows, the merge's fold and the task
   each validating it; about once for the sum, whose task folds from the record the merge checked. The rkyv check is
   5 to 15% of the archived merge's cycles.
10. **The allocator.** The system's malloc moves the merge's cpu a row less than a tenth from mimalloc's, resident
    and archived: the merge allocates a few times a partition, not a row's bytes.
