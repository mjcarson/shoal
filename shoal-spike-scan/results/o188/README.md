# O188's A/B/C: a resident partition's encode step on its loop

## What was measured

[O188](../../../docs/src/appendix/optimizations.md#o188-a-resident-partitions-encode-step-costs-its-loop-about-half-a-microsecond)
was found by [X42](../../../docs/src/future-work/scans/scan-executors-priced.md). In process, a resident scan's loop
steps cost about half a microsecond a row: half of what the scan cost its shards. As decided with the user, it was taken
up as three sides, profiled first, and measured in process on europa and on titan's resident arms. The choice between
the sides was left to the user after both.

- **Side A** is the tree before, with the harness: `7c849dcf`, whose harness also chooses its allocator.
- **Side B** is `08bff8ba`, the same answers made cheaper:
  - one serializer for an encode step (`StepSerializer`), each partition written into a buffer reserved at its
    counted size;
  - a sorted piece written from its rows where they lie (`SortedPartition::piece_ref`, `PieceRef`), never cloned
    first;
  - the copy deadline's clock read every fourth row.
- **Side C** is `f3a4991b`, B with the page's filter and projection applied on the loop:
  - a scan's page in rows that filters or projects carries its spec to its encode steps;
  - an unsorted table's step drops a loaded row its filter drops (`Captured::Dropped`), and builds a kept row as its
    projection (`Captured::Projected`);
  - each counts toward its page's bounds by its row's estimate.

[The predictions](predictions.md) were written before any side ran in release. The raw runs, the profiles' runs and the
scripts that took them are in `../shoal-benchmarks/shoal-spike-scan/results/o188/`.

## Side A's profile

**How.** `perf.sh` recorded a whole run of the harness on the shard's cpu (cpu 8) at 1 kHz. Side A was built as one
codegen unit with line tables and frame pointers. DWARF unwinding, at 8 KiB and at 64 KiB of stack, left most of the
shard's async polls with no frame, so frame pointers were used. `perf-groups.py` put each sample in its part, and split
the encode steps' samples by what they were doing. The figures in the profiled build ran higher than in the A/B's,
under perf and with frame pointers; its shares are what it is for. The profiles are
`../shoal-benchmarks/shoal-spike-scan/results/o188/profile/prof-a-{system,mimalloc}.data`, beside each run's lines, and
their groups are [profile-system.md](profile-system.md) and [profile-mimalloc.md](profile-mimalloc.md).
`a-release-runs.txt` is side A's first release run, without perf, which the checkpoint quoted.

**What it found.** The encode steps were about three quarters of the loop steps' cost, and the captures the rest:

| A kibibyte item's encode step | System's malloc | mimalloc |
| --- | ---: | ---: |
| The allocator | 74% | 48% |
| `realloc` alone | 60% | 35% |
| Copies (`memmove`) | 10% | 20% |
| A serializer built a row (`Serializer::new`, its arena) | 8.5% | 15.5% |
| The serialization proper | 1% | 7% |
| The step's own work | 5% | 5% |
| The deadline's clock | 1.3% | 1.9% |
| The key's lookup and its hash | 1.0% | 1.8% |

- `rkyv::to_bytes` grows its buffer from empty, so a kibibyte row's buffer was grown several times and its body copied
  as it grew, and every row built a serializer of its own. A key's lookup, which the plan took to be its misses, was
  about a hundredth.
- A sorted table of a hundred kibibyte rows a partition spent 42 to 52% of its steps in `SortedPartition::piece`,
  cloning each row into a partition of its own, and 26 to 30% copying them.
- The test binary allocates with the system's malloc; every Shoal node program runs mimalloc. The harness was given
  the choice (`SHOAL_SCAN_CPU_ALLOCATOR`), and the A/B ran on both.

**Found on the way.** The events' scans took 1.91 to 2.01 s, where their shard's threads spent about 0.3 s. A sorted
partition written fresh keeps `check_disk` after its merge, so the scan read 1,946 archived records for its 2,000
resident partitions, each paced by its device's share. It is filed as
[O210](../../../docs/src/appendix/optimizations.md#o210-a-sorted-partition-written-fresh-stays-an-overlay-after-its-merge-so-a-scan-reads-its-archive)
and is not O188's change; every side's events ran at the same 2.0 s.

## In process

**How.** `what_an_encode_step_costs` (`shoal/tests/scan_cpu.rs`, ignored), and `inproc-report.py` turned its runs into
[the tables](inproc-cgu1-report.md).

- **The data.** One shard. Unsorted items of 64 B and of a kibibyte, 200,000 of each, a partition each; beside the
  kibibyte items, 200,000 sorted events of a kibibyte, a hundred a partition. Every row resident.
- **The ways.** Each table read whole through the client: the items in rows, filtered to one kind in a hundred,
  projected to their titles and summed; the events in rows and filtered.
- **Where.** On europa, in release, every side built as one codegen unit (`CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1`):
  - the shard on cpu 8, the client on 12 to 14, storage on the Optane;
  - the tmdb node stopped, and reef.service never touched;
  - governor `powersave` throughout.
- **Rounds.** Four rounds a side in the order A B C C B A B C A A C B (`inproc-cgu1.sh`), each round on the system's
  allocator and on mimalloc in turn, their order alternating by round. A round's figure is the median of its three
  runs, and a side's the median over its rounds, `[least, greatest]`.

**The encode steps' own cpu a row** (ns):

| Way | Allocator | A | B | C | B/A | C/A |
| --- | --- | --- | --- | --- | --- | --- |
| kibibyte items, rows | system | 422 [420, 423] | 298 [298, 299] | 277 [270, 277] | **0.707** | 0.655 |
| kibibyte items, rows | mimalloc | 357 [351, 360] | 329 [310, 329] | 300 [289, 308] | **0.923** | 0.842 |
| kibibyte items, filtered | system | 415 [411, 418] | 302 [288, 302] | 52.5 [52.2, 52.6] | 0.726 | **0.126** |
| kibibyte items, filtered | mimalloc | 326 [325, 330] | 302 [287, 309] | 54.4 [53.5, 55.2] | 0.927 | **0.167** |
| kibibyte items, projected | system | 409 [402, 415] | 298 [298, 299] | 130 [127, 137] | 0.730 | **0.318** |
| kibibyte items, projected | mimalloc | 313 [311, 316] | 293 [284, 295] | 86.3 [83.9, 91.4] | 0.937 | **0.276** |
| 64 B items, rows | system | 235 [231, 249] | 201 [197, 212] | 185 [182, 189] | 0.855 | 0.786 |
| 64 B items, rows | mimalloc | 201 [201, 204] | 196 [195, 198] | 188 [187, 189] | 0.973 | 0.934 |
| events, rows | system | 286 [279, 289] | 174 [173, 176] | 176 [175, 178] | **0.607** | 0.613 |
| events, rows | mimalloc | 286 [281, 287] | 186 [185, 186] | 176 [175, 179] | **0.650** | 0.615 |

Every ratio here is disjoint, but 64 B items' rows on mimalloc, B against A (0.973 is disjoint; 0.976 and 0.969 for
their projected and filtered ways are not).

**The shard's cpu a row** (ns), its threads' own time, its connection's writer's included:

| Way | Allocator | A | B | C | B/A | C/A |
| --- | --- | --- | --- | --- | --- | --- |
| kibibyte items, rows | system | 1,569 [1,549, 1,589] | 1,436 [1,431, 1,440] | 1,411 [1,403, 1,417] | 0.916 | 0.899 |
| kibibyte items, rows | mimalloc | 1,434 [1,427, 1,454] | 1,413 [1,390, 1,421] | 1,381 [1,360, 1,386] | 0.985 | 0.963 |
| kibibyte items, filtered | system | 1,270 [1,253, 1,274] | 1,143 [1,132, 1,148] | 785 [784, 789] | 0.900 | **0.618** |
| kibibyte items, filtered | mimalloc | 1,119 [1,117, 1,131] | 1,101 [1,081, 1,107] | 759 [752, 765] | 0.984 | **0.678** |
| kibibyte items, projected | system | 1,407 [1,393, 1,444] | 1,287 [1,282, 1,290] | 1,020 [1,010, 1,029] | 0.915 | **0.725** |
| kibibyte items, projected | mimalloc | 1,214 [1,213, 1,214] | 1,195 [1,183, 1,203] | 907 [903, 917] | 0.984 | **0.747** |
| events, rows | system | 1,479 [1,465, 1,504] | 1,363 [1,360, 1,370] | 1,413 [1,406, 1,448] | 0.922 | 0.955 |
| events, rows | mimalloc | 1,467 [1,440, 1,473] | 1,361 [1,347, 1,377] | 1,404 [1,378, 1,418] | 0.928 | 0.957 |

The wall time follows the shard's cpu, as predicted: a filtered scan of kibibyte items took 0.627 times A's time under the
system's malloc and 0.684 under mimalloc on C, 0.902 and 0.981 on B.

**What it says.**

- **B makes every encode step cheaper, by what the allocator costs.** Under the system's malloc a kibibyte row's step
  costs 0.707 times what it did, and under mimalloc 0.923. Its shard pays 0.916 and 0.985 times. A sorted piece written
  where its rows lie costs 0.607 to 0.650 times a cloned one, on either allocator.
- **C makes a filtered or projected scan's steps cheap, and its shard's whole cost falls by a quarter to a third.** A
  kibibyte item the filter drops costs its step about 53 ns, against 302 on B. A filtered scan costs its shard 0.618 to
  0.678 times A's, a projected one 0.725 to 0.747.
- **C costs its shard more than B on the events, 1.024 to 1.037 times, disjoint**, though still less than A. C's change
  does not reach a sorted table's steps. C's steps also cost less than B's in ways it does not change: rows, 0.913 to
  0.927. Both are not placed; built as one codegen unit, the code beside C's is laid out otherwise.
- **C's filtered pages are a page more.** Every side kept the same rows, and the same pages a way, but for C's filtered
  scans: 8 pages against 7 at 64 B, 53 against 52 at a kibibyte. A dropped row counts toward its page by its estimate,
  a little more than its archived bytes, so a page fills a little sooner.

**The rules, as predictions.md set them.**

1. **B is eligible on both allocators.** A kibibyte item's encode cpu a row in rows is lower than A's, disjoint, and no
   way is slower than A beyond its ranges by its shard's cpu, its client's or its wall time.
2. **C's first clause held on both**: its filtered and projected kibibyte items' encode cpu a row is lower than B's,
   disjoint. **Its second clause held on mimalloc and missed on the system's malloc**: a filtered scan of 64 B items
   cost its client 6.88 ns a row [6.85, 7.21] against A's 6.51 [6.24, 6.70], 1.057 times. That is the extra page, about
   74 µs a run; no shard or wall figure of C was slower than A's.

**The predictions.**

- Held: 1 (captures and encodes about one to three), 2 (42 to 48 keys a step), 3 (every way of kibibyte items within a
  tenth), 4 (64 B at 0.56 of a kibibyte), 5 (the events at 286 ns), 7 under the system's malloc (0.707), 8 under it
  (0.855), 12 under it (0.436 of B), 13 (0.618 and 0.678).
- Missed: 6, the profile's split, badly: the allocator was 48 to 74% where 20 to 30% was predicted, and the lookup 1 to
  2% where 10 to 20% was. 7 and 8 under mimalloc, smaller than predicted. 9 missed favourably: the events' steps fell
  to 0.607 to 0.650. 10 was mixed: the shard saved 133 ns of a kibibyte row under the system's malloc and 21 under
  mimalloc. 11 missed favourably: C's filtered steps were 0.17 to 0.18 of B's, against 0.2 to 0.4 predicted. 14 missed
  both ways: C was cheaper than B in its steps on rows and sums, and dearer on the events. 15 missed by the extra page.

## On titan

**How.** M24's exit harness (`m24-exit-lab.sh`) with sides, its pace sweep's resident arms (`PACE_ONLY=1`):

- **The node.** `m24-node`, the product's standalone node on mimalloc, on titan (Zen1, five shards), each side's built
  with znver1 at its commit in a worktree of its own (`target/lab/o188-lab/wt-{a,b,c}`).
- **The arms.** A node made fresh and loaded with a million tagged rows of about a kibibyte, every one resident, and
  the reference cell beside a scan of them from europa over the lab's gigabit at the default share (25%): in rows
  (`p25`), filtered to one tag in a hundred, and projected to its id and tag, the last two repeated for as long as a
  scan in rows takes. The control is the cell alone.
- **Rounds.** Four. In each, every way on each side in turn, the sides in the order A B C rotated by the round, each
  side's node program staged with the node stopped; then the control once, on side A. Every scan handed out every
  row once, 36 of 36, and no cell operation failed. Both hosts were held and put back, identical to their snapshots.
- `lab-report.py` set the sides beside each other ([the tables](lab-report.md)); `m24-exit-report.py` wrote the
  harness's own report beside the captures. A side's figure is the median of its rounds, `[least, greatest]`.

**The cell's read p99 beside the scan** (µs; the control's 460 [452, 463]):

| Way | A | B | C | B/A | C/A |
| --- | --- | --- | --- | --- | --- |
| in rows, 25% of the link | 896 [865, 951] | 832 [788, 876] | 924 [854, 985] | 0.928 | 1.031 |
| projected | 1,756 [1,689, 2,044] | 1,738 [1,500, 1,926] | 1,101 [948, 1,340] | 0.990 | **0.627 (disjoint)** |
| filtered | 2,337 [2,277, 2,465] | 2,252 [1,750, 2,485] | 1,116 [958, 1,235] | 0.964 | **0.478 (disjoint)** |

**The scan's steps on the node, a row read:**

| Way | Figure | A | B | C | B/A | C/A |
| --- | --- | --- | --- | --- | --- | --- |
| in rows | scan steps' own cpu, µs | 1.31 [1.29, 1.37] | 1.10 [1.06, 1.12] | 1.10 [1.09, 1.11] | 0.836 | 0.836 |
| projected | the same | 1.06 [1.03, 1.08] | 0.87 [0.85, 0.90] | 0.46 [0.46, 0.48] | 0.825 | **0.438** |
| filtered | the same | 1.05 [1.03, 1.05] | 0.84 [0.83, 0.86] | 0.40 [0.39, 0.40] | 0.800 | **0.376** |
| in rows | encode steps' own cpu, ns | 972 [949, 1,019] | 763 [736, 784] | 761 [748, 777] | 0.786 | 0.784 |
| projected | the same | 756 [735, 771] | 580 [568, 595] | 180 [176, 186] | 0.767 | 0.238 |
| filtered | the same | 778 [760, 781] | 575 [566, 584] | 132 [129, 133] | 0.739 | 0.169 |

Every ratio of the steps is disjoint. The node's whole cpu a row read, the cell's work in it, moved within its ranges
but for C's filtered scan, 0.836 times A's, disjoint.

**What it says.**

- **On the product's node and allocator, B's steps cost 0.74 to 0.84 times A's**, and nothing the cell sees moved
  past its ranges.
- **C halves the cell's read tail beside a filtered scan, and takes a third off it beside a projected one.** Those are
  the scans the link-pace sweep found moved the cell's read p99 most
  ([3.19 times](../../../docs/src/future-work/scans/link-pace.md#the-sweep)), every row read and encoded by the node
  and almost nothing sent. Here they moved it 5.02 and 3.75 times on A, and 2.39 and 2.36 times on C.
- A scan in rows is C's as it is B's, and its cell the same within its ranges.

## The choice

The user chose on 2026-12-04, on both legs' figures, to **keep B and C**. B passed both its rules on both allocators;
C passed its first on both and its second on mimalloc, missing it under the system's malloc by a filtered scan of 64 B
items' extra page, 0.4 ns a row of its client's cpu. C's change is the larger, moving W5's filter and projection onto
the loop for a loaded unsorted row, and the one the cell beside a filtered or projected scan sees.
