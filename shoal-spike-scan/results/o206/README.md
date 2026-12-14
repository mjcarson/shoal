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
| of it, the range's window (`RangeParts::window`, its iterators) | +19.1 | +19.1 | +28.5 | +20.4 |
| of it, its parts' drops and refcounts | small | +3.3 | +24.0 | small |
| The answer's range (`scan_reply`, `into_range`: heads, gap slices, the parts' vector) | +33.9 | +36.2 | +33.1 | +34.3 |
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
  folds it. A body in partitions moves each into its range as a buffer of the heap's (`StepCopy::into_vec`), freed once
  its frames are written. So each step allocates afresh and copies into cold memory: 38 and 25 ns a kibibyte row more.
  O206 was filed before O202.
- **The pages' tasks save 37 to 124 ns a row**, the rows' fold and its copy. Every other part moved within a few ns.
