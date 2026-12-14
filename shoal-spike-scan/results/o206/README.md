# O206: where a scan in partitions spends its shard's cpu outside its counted parts

## What was asked

[O206](../../../docs/src/appendix/optimizations.md#o206-a-scan-in-partitions-costs-its-shard-more-than-one-in-rows-outside-every-counted-part)
was found by [O175's A/B](../o175/README.md#what-a-scan-in-partitions-still-costs). After O175, a resident scan in
partitions at the largest page still cost its shard more cpu a row than the same scan in rows: 1,704.6 ns against
1,521.2 at a kibibyte, and 1,133.2 against 1,051.2 at 64 B, on the test binary's system malloc. The excess lies outside
every part the scan class counts. F132 says a scan in partitions is the one its node spends less on.

As decided with the user (2026-12-14), it is profiled first and nothing is built until the placement is brought back.
Every run is taken on mimalloc, the node's allocator, and on the system's malloc, and is judged on mimalloc.

## How it was run

- **The harness.** [`what_a_body_in_partitions_costs`](../../../shoal/tests/scan_cpu.rs) (ignored), O175's.
  - One shard, and an unsorted table of 200,000 items, each a partition of its own. There are two tables, one of
    kibibyte rows and one of 64 B rows.
  - Each table is scanned whole through the client three ways: in rows at the largest page, and in partitions at a
    page's default bounds and at the largest. It is scanned resident first, then archived.
  - Three runs a way. Since `0d56a4e3` each line names its allocator and its run's start and end on the monotonic
    clock.
- **The build.** Side A, `0d56a4e3`, in `target/lab/o206-ab/wt-a` ([build-a.sh](build-a.sh)), built twice:
  - at one codegen unit, as the A/Bs since O188 build it, for today's gap;
  - with line tables and frame pointers, Rust's and mimalloc's C, for the profile.
- **The host.** Europa, release:
  - the shard on cpu 8 (`SHOAL_O175_EXCLUDE_CORES=0,...,7`), the client on 12 to 14;
  - storage on the Optane, the `powersave` governor as for O175;
  - the tmdb node stopped for the runs and started after ([run-profile.sh](run-profile.sh)), and `reef.service` left
    alone on cpu 15.
- **[profile.sh](profile.sh)** first takes today's gap, one run of the test on each allocator. It then records the same
  test on each allocator under `perf record -C 8 -e cycles -F 4000 --call-graph fp -k mono`.
- **[perf-groups.py](perf-groups.py)** puts each sample in its run by its time, and in a part by the first marker its
  stack names: the writer, the answer's range, an encode step, a capture, a task, a reader, a merge, or the reactor. It
  then splits each part by group, user and kernel, in ns a row: a group's share of the way's cycles times the shard's
  measured cpu a row. [gap-report.py](gap-report.py) prints each way's median run.

The raw runs and profiles are in `../shoal-benchmarks/shoal-spike-scan/results/o206/profile/`.

## Today's gap

O176 to O205 landed after O175's figures. Today a resident scan in partitions at the largest page costs its shard 1.024
times the same scan in rows a kibibyte row and 1.070 a 64 B row, on mimalloc. Outside the parts the scan class counts it
still spends 104 to 125 ns a row more, in every state, on either allocator.

Each figure below is a way's median run of one run of the test ([gap-a-mimalloc.txt and gap-a-system.txt](../../../../shoal-benchmarks/shoal-spike-scan/results/o206/profile/)),
partitions at the largest page less rows at the largest page, in ns a row:

| Row | State | Allocator | Shard | Loop steps | Merges | Tasks | Outside them | Shard, partitions/rows |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 KiB | resident | mimalloc | +29.2 | +45.8 | -0.7 | -123.2 | +107.4 | 1.024 |
| 1 KiB | resident | system | +45.5 | +41.9 | -2.0 | -128.9 | +134.5 | 1.038 |
| 64 B | resident | mimalloc | +59.7 | +22.9 | -0.8 | -66.5 | +104.2 | 1.070 |
| 64 B | resident | system | +71.4 | +23.9 | +0.9 | -70.1 | +116.7 | 1.082 |
| 1 KiB | archived | mimalloc | +50.4 | -0.3 | +37.0 | -102.6 | +116.3 | 1.025 |
| 1 KiB | archived | system | +82.0 | -0.0 | +46.2 | -126.1 | +161.9 | 1.039 |
| 64 B | archived | mimalloc | +78.3 | -0.2 | -4.6 | -41.8 | +124.9 | 1.072 |
| 64 B | archived | system | +76.9 | -0.1 | -3.7 | -53.8 | +134.5 | 1.068 |

The resident ratios are smaller than O175's 1.12 and 1.08 on the system's malloc. Since O175 the rows' tasks and the
merges cost less, and archived scans run four times as fast (2.26 s against 8.0 for a kibibyte's), so the gap is
the same in ns a row against a smaller whole.

## Where it goes

[groups-a-mimalloc.md](../../../../shoal-benchmarks/shoal-spike-scan/results/o206/profile/groups-a-mimalloc.md) and
[groups-a-system.md](../../../../shoal-benchmarks/shoal-spike-scan/results/o206/profile/groups-a-system.md) hold every
part, group and leaf. Each figure here is in ns a row under perf, partitions at the largest page less rows at the
largest page, on mimalloc:

| Part, group | 1 KiB resident | 64 B resident | 1 KiB archived | 64 B archived |
| --- | ---: | ---: | ---: | ---: |
| The writer, all of it | +73.6 | +76.5 | +107.3 | +78.6 |
| of it, the kernel's copy from the frame's iovecs (`_copy_from_iter`) | +36.4 | +35.3 | +34.7 | +32.5 |
| of it, the range's window ([`RangeParts::window`](code:shoal-core/src/server/objects/range.rs::RangeParts::window), its iterators) | +19.1 | +19.1 | +28.5 | +20.4 |
| of it, its parts' drops and refcounts | small | +3.3 | +24.0 | small |
| The answer's range ([`scan_reply`](code:shoal-core/src/server/shard/scan.rs::scan_reply), `into_range`: heads, gap slices, the parts' vector) | +33.9 | +36.2 | +33.1 | +34.3 |
| The encode steps | +48.5 | +6.4 | | |
| of them, allocations (`mi_heap_page_collect`, `_mi_page_free_collect`) | +38.1 | +2.0 | | |
| of them, the copies into the room | +25.3 | +20.7 | | |
| The pages' tasks | -123.7 | -60.0 | -94.7 | -37.0 |

On the system's malloc the same parts move by about the same: the writer +77.9 to +157.9, the answer's range +35.1 to
+37.1, the kernel's copy +40.5 at a resident kibibyte, and the encode steps' allocations +31.1.

- **Two parts a partition cost the writer and the kernel.** A body in partitions is two range parts a partition: a slice
  of the gaps' buffer and its root. A 256 KiB data frame of 64 B rows is about 3,000 iovecs, sent 1,024 a `sendmsg`.
  The kernel copies each iovec on its own, about 17 ns each beyond the bytes. A rows body is a few 64 KiB parts a page,
  and its frames are copied at the bytes' own speed.
- **Building the range costs about 35 ns a row** wherever the page is: a head and padding written per partition, a
  `Bytes::slice` of the gaps per partition (an atomic increment, and a decrement at the drop), and a vector of 2N + 1
  parts. It runs in `scan_reply`, outside every counted part.
- **A resident body in partitions takes its copies out of their thread's room.** Since O202 an encode step's copy is
  taken from room its thread keeps, and given back when it is dropped there. A rows body's task drops each copy as it
  folds it. A body in partitions moves each into its range as a buffer of the heap's ([`StepCopy::into_vec`](code:shoal-core/src/server/tables/walk/serializer.rs::StepCopy::into_vec)), freed once
  its frames are written. So each step allocates afresh and copies into cold memory: 38 and 25 ns a kibibyte row more.
  O206 was filed before O202.
- **The pages' tasks save 37 to 124 ns a row**, the rows' fold and its copy. Every other part moved within a few ns.

## The candidate, chosen with the user

Small roots laid into the body's own buffers (`41533423`). [`PartitionBody::into_range`](code:shoal-core/src/server/tables/walk/body.rs::PartitionBody::into_range) copies each root of at most
[`LAID_ROOT_MOST`](code:shoal-core/src/server/tables/walk/body.rs::LAID_ROOT_MOST) (2 KiB) into buffers of at most [`LAID_BUFFER`](code:shoal-core/src/server/tables/walk/body.rs::LAID_BUFFER) (64 KiB, a rows body's chunk), behind its head and
before its padding, a part each buffer. A laid root is dropped there, on the thread that walked it, so an encode step's
copy goes back to the room its thread keeps and a read record lets its read's buffer go. A larger root is still a part
of its own where it lies. The wire is unchanged.

[The predictions](predictions.md) and the rule were written before it was built. On the tree before,
`a_bodys_small_roots_are_laid_and_their_copies_kept` failed with *1,000 small partitions, 240000 bytes, in 2001 parts*
(`../shoal-benchmarks/shoal-spike-scan/results/o206/unit-before.txt`).

## The A/B

- **The sides.** Side A is `0d56a4e3`, the harness's commit; side B is `41533423`, the candidate. Each is built as
  one codegen unit ([build-a.sh](build-a.sh), [build-b.sh](build-b.sh)).
- **The rounds.** Four a side, A B B A B A A B, each on mimalloc and on the system's malloc in turn, the order
  alternating by round ([inproc-cgu1.sh](inproc-cgu1.sh), [run-inproc-cgu1.sh](run-inproc-cgu1.sh)).
- **The host.** Europa, as above, with the tmdb node stopped for the rounds and started after.
- **The figures.** [inproc-report.py](inproc-report.py) wrote [the tables](inproc-cgu1-report.md); the raw runs are
  in `../shoal-benchmarks/shoal-spike-scan/results/o206/inproc-cgu1/`. A round's figure is its median run of three by
  the shard's cpu.

The shard's cpu, in ns a row. Each figure is a side's median over its rounds, with its range:

| State | Row | Way | mimalloc A | mimalloc B | B/A | system B/A |
| --- | --- | --- | --- | --- | --- | --- |
| resident | 64 B | partitions, max page | 919.5 [917.7, 921.7] | 851.3 [848.8, 852.6] | **0.926**, disjoint | 0.914, disjoint |
| resident | 64 B | partitions, default page | 976.8 [975.2, 978.1] | 918.5 [913.0, 920.6] | 0.940, disjoint | 0.915, disjoint |
| resident | 64 B | rows, max page | 853.8 [849.5, 858.3] | 844.6 [838.7, 849.1] | 0.989, disjoint | 0.994 |
| resident | 1 KiB | partitions, max page | 1,251.5 [1,241.0, 1,262.7] | 1,216.5 [1,171.5, 1,239.2] | **0.972**, disjoint | 0.937, disjoint |
| resident | 1 KiB | partitions, default page | 1,262.1 [1,260.8, 1,267.2] | 1,181.1 [1,170.7, 1,188.6] | 0.936, disjoint | 0.934, disjoint |
| resident | 1 KiB | rows, max page | 1,171.5 [1,167.2, 1,213.7] | 1,177.0 [1,167.5, 1,208.0] | 1.005 | 0.989 |
| archived | 64 B | partitions, max page | 1,163.5 [1,159.0, 1,173.4] | 1,093.3 [1,083.9, 1,097.1] | 0.940, disjoint | 0.944, disjoint |
| archived | 64 B | partitions, default page | 1,270.8 [1,246.9, 1,286.0] | 1,197.9 [1,189.2, 1,210.3] | 0.943, disjoint | 0.954, disjoint |
| archived | 64 B | rows, max page | 1,085.6 [1,079.5, 1,089.4] | 1,096.6 [1,089.5, 1,100.6] | **1.010, disjoint** | 1.002 |
| archived | 1 KiB | partitions, max page | 2,101.7 [2,087.1, 2,134.6] | 2,031.1 [2,016.8, 2,062.3] | 0.966, disjoint | 0.947, disjoint |
| archived | 1 KiB | partitions, default page | 2,305.5 [2,294.7, 2,321.1] | 2,245.6 [2,229.0, 2,263.0] | 0.974, disjoint | 0.977, disjoint |
| archived | 1 KiB | rows, max page | 2,071.2 [2,059.7, 2,100.1] | 2,061.8 [2,035.9, 2,084.6] | 0.995 | 0.993 |

- **Every scan in partitions spent less of its shard, the ranges disjoint**, on both allocators: 2.6 to 7.4% on
  mimalloc and 2.3 to 8.6% on the system's malloc.
  - Resident scans in partitions finished sooner where the cpu fell most: 64 B 0.941 and 0.954, a kibibyte's default
    page 0.945, all disjoint. A kibibyte's largest page ran 0.989, overlapping.
  - Archived scans' wall time is the device's pace, the same within its ranges.
- **What fell is outside the counted parts.** A resident 64 B largest page's outside fell from 271.4 to 206.7 ns a row
  (0.761, disjoint). A kibibyte's default page's fell from 465.2 to 417.8 (0.898, disjoint), and its loop steps from
  462.5 to 424.9 (0.919, disjoint): its copies cycle through their thread's room again.
- **Every run on both sides took the same pages and bytes**, and its archive reads within their ranges. The body's
  bytes are the same.

Against the same side's scan in rows at the largest page:

| State | Row | mimalloc A | mimalloc B | system A | system B |
| --- | --- | ---: | ---: | ---: | ---: |
| resident | 1 KiB | 1.068 | **1.034** | 1.053 | 0.997 |
| resident | 64 B | 1.077 | 1.008 | 1.079 | 0.992 |
| archived | 1 KiB | 1.015 | 0.985 | 1.035 | 0.987 |
| archived | 64 B | 1.072 | 0.997 | 1.058 | 0.997 |

A scan in partitions now costs its shard no more than one in rows, within 1%, in every way but one: a resident
kibibyte row's largest page on mimalloc, 1.034 times, 39.5 ns a row.

## What a kibibyte's largest page still costs

| Part, ns a row, mimalloc side B | Rows, max page | Partitions, max page | Partitions, default page |
| --- | ---: | ---: | ---: |
| Loop steps | 409.5 | 460.9 | 424.9 |
| Merges and readers | 308.5 | 308.5 | 298.6 |
| Tasks | 154.9 | 37.3 | 37.7 |
| Outside them | 305.5 | 407.4 | 417.8 |

- **The copy moved; it did not grow.** The rows' tasks copy each row into the page's chunks, 117 ns a row more than
  partitions' tasks. A body in partitions now lays each root in `into_range`, outside every counted part, 102 to 112
  ns a row more there. One copy is where the other was.
- **The loop steps are what is left.** At the largest page they cost 51 ns a row more than in rows; at the default
  page, 15.
  - The likely cause, not measured: a largest page's copies pass the room a thread keeps. That page is about 3,900
    kibibyte partitions, each copy in a class of 1,280 bytes: about 5.0 MB against the 4 MiB a thread keeps
    ([`STEP_COPIES_KEPT_BYTES`](code:shoal-core/src/server/tables/walk/serializer.rs::STEP_COPIES_KEPT_BYTES)). So a part of each page's copies is freed as it is laid, and the next page's steps
    allocate it afresh.
  - A default page's 1 MiB of copies fits.
  - Filed as
    [O232](../../../docs/src/appendix/optimizations.md#o232-a-resident-kibibyte-scan-in-partitions-at-the-largest-page-still-costs-its-encode-steps-more-than-in-rows).

## The predictions, held or missed

1. **Resident, 64 B, largest page, 0.91 to 0.95 and within 2% of rows: held.** 0.926, disjoint, and 1.008 times rows.
2. **Resident, a kibibyte, largest page, 0.91 to 0.95 and below rows: missed.** 0.972, disjoint, and 1.034 times
   rows. Its copies cycle through the room at a page's default bounds, but not at the largest page (above).
3. **Resident, default page, 0.91 to 0.96: held,** 0.936 and 0.940.
4. **Archived, 64 B, 0.93 to 0.97: held,** 0.940 and 0.943.
5. **Archived, a kibibyte, 0.96 to 1.00: held,** 0.966 and 0.974. A copy of a read root cost less than its part did.
6. **Rows within side A's ranges: missed by the letter, twice, on mimalloc,** in opposite directions, on a path the
   change does not touch:
   - the archived 64 B scan, 1.010, disjoint by 0.1 ns, every one of its parts overlapping, 1.002 on the system's
     malloc;
   - the resident 64 B scan, 0.989, disjoint the other way.

   Every other way in rows was within its ranges.
7. **The same pages, rows and bytes: held,** and the archive reads within their ranges.
8. **Wall time: held.** It fell with the cpu where resident scans spent most less, and archived scans kept the
   device's pace.
9. **The system's malloc in the same direction: held.** Its resident kibibyte largest page fell further, 0.937.
10. **The unit test: held.** 2,001 parts and no copy kept on side A; a part a buffer and every copy kept on side B.

## What was decided

- **Clause 1 held.** On mimalloc a resident scan in partitions at the largest page spent less of its shard, the
  ranges disjoint, at 64 B (0.926) and at a kibibyte (0.972).
- **Clause 2 failed by its letter on one figure, on mimalloc alone.** The archived 64 B scan in rows ran 1.010 times,
  disjoint by 0.1 ns. That is a path the change does not touch: every part of it and every run overlapped, and it was
  1.002 on the system's malloc. Clause 2 held on the system's malloc.
- As the rule says, the result went to the user, who decided (2026-12-14) to **apply O206 as built** (`41533423`).
- What a resident kibibyte scan in partitions still costs at the largest page is
  [O232](../../../docs/src/appendix/optimizations.md#o232-a-resident-kibibyte-scan-in-partitions-at-the-largest-page-still-costs-its-encode-steps-more-than-in-rows).
