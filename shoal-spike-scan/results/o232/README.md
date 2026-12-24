# O232: a resident kibibyte scan in partitions at the largest page and its encode steps' room

## What was asked

[O232](../../../docs/src/appendix/optimizations.md#o232-a-resident-kibibyte-scan-in-partitions-at-the-largest-page-still-costs-its-encode-steps-more-than-in-rows)
was left by [O206's A/B](../o206/README.md#what-a-kibibytes-largest-page-still-costs). After O206 a resident scan of one
kibibyte row a partition, in partitions at the largest page, cost its shard 1.034 times the same scan in rows on stock
mimalloc: 1,216.5 ns a row against 1,177.0. Its loop steps cost 51 ns a row more than rows' and 36 more than its own
at a page's default bounds. The likely cause was not measured: a largest page's copies pass the 4 MiB a thread keeps
for them ([`STEP_COPIES_KEPT_BYTES`](code:shoal-core/src/server/tables/walk/serializer.rs::STEP_COPIES_KEPT_BYTES), O202).

As decided with the user (2026-12-24):
- **First the count.** Count the copies a step makes afresh against those it takes from the room, at each page size.
- **Then the candidate.** Go straight on to it if the count confirms the overflow.
- **The rule.** Judge it on stock mimalloc, as O206 measured. Run a node's mimalloc setting and the system's malloc
  beside it.

## How it was run

- **The harness.** [`what_a_body_in_partitions_costs`](../../../shoal/tests/scan_cpu.rs) (ignored), O175's and O206's.
  Since `41f08e92` each run's line also counts its shard threads' minor faults (`shards_minor_faults`).
- **The host.** Europa, release, one shard on cpu 8 and the client on 12 to 14, storage on the Optane, the `powersave`
  governor. Europa's tmdb node was stopped for each run and started after, and `reef.service` left alone.
- **The builds.** Each side was built at one codegen unit into its own target dir on the Optane, one after the other
  ([build-a.sh](build-a.sh), [build-b.sh](build-b.sh)).

## The count

[run-count.sh](run-count.sh) ran the harness once on side A (`41f08e92`), on stock mimalloc, under
[`o232-copies.bt`](../o232-copies.bt). The script counts each `mi_malloc_aligned` of 1,280 bytes at 16 on the shard's
cpu: that is a kibibyte copy's class's room, so each such call is a copy made afresh. Each count is put in its run by
the monotonic clock. The uprobe costs every allocation a trap, so the run's timings are not read. The raw counts are in
`../shoal-benchmarks/shoal-spike-scan/results/o232/count/`.

| Resident, a kibibyte | Pages | Rows a page | Copies made afresh, runs 2 and 3 | A page | Shard's minor faults |
| --- | ---: | ---: | ---: | ---: | ---: |
| Rows, largest page | 52 | 3,846 | 0 and 846 | 0 to 16 | 256 and 150 |
| Partitions, default page | 205 | 976 | 0 and 0 | 0 | 0 and 0 |
| Partitions, largest page | 52 | 3,846 | 29,019 and 29,011 | 558 | 3 and 0 |

- **The overflow is real.** A largest page's 3,846 copies want 4.9 MB of room in their class of 1,280 bytes. A thread
  keeps 4 MiB, 3,276 of them, so about 570 a page are freed as the body lays them, and the next page's steps make them
  afresh. A default page's 976 copies fit.
- **The unit test says the same.** `a_largest_page_of_copies_goes_back_to_its_room` failed on the tree before: *a
  largest page of 3912 copies of 1025 bytes kept 3276 of them* (`unit-before.txt`).
- **It does not fault.** The made copies cost mimalloc's slow paths and cold room for about one copy in seven.

## The candidate

`511feb99` (reverted): `STEP_COPIES_KEPT_BYTES` became a page's largest answer and a quarter (5 MiB). That is the most
room a page's laid copies' classes give them: every root a body lays is at most 2 KiB behind a 32-byte head, so 5.01
MB at most, under both the answer's bound and the rows'. `KeptCopies` carried its own bound, so a page's chunk roots
kept the 4 MiB O230 measured. The unit test passed on it. [The predictions](predictions.md) and the rule were written
before it was built.

## The A/B

- **The sides.** Side A is `41f08e92`, the harness. Side B is `511feb99`, the candidate.
- **The rounds.** Eight, A B B A B A A B, each on three allocators in turn, the order rotating by round
  ([inproc.sh](inproc.sh), [run-inproc.sh](run-inproc.sh)):
  - stock mimalloc;
  - mimalloc at a node's setting (`MIMALLOC_PURGE_DELAY=100 MIMALLOC_GENERIC_COLLECT=1000000 MIMALLOC_PURGE_BUDGET=50`);
  - the system's malloc.
- **The figures.** [inproc-report.py](inproc-report.py) wrote [the tables](inproc-cgu1-report.md); the raw runs are
  in `../shoal-benchmarks/shoal-spike-scan/results/o232/inproc-cgu1/`. A round's figure is its median run of three by
  the shard's cpu, and a side's is its median over its rounds, with its range.

The resident kibibyte scans, the shard's cpu in ns a row:

| Allocator | Way | A | B | B/A |
| --- | --- | --- | --- | --- |
| stock mimalloc | rows, largest page | 1,158.1 [1,152.5, 1,256.5] | 1,158.6 [1,156.7, 1,160.9] | 1.000 |
| stock mimalloc | partitions, default page | 1,127.3 [1,116.8, 1,168.1] | 1,139.4 [1,134.7, 1,144.6] | 1.011 |
| stock mimalloc | **partitions, largest page** | **1,120.4** [1,116.8, 1,220.8] | **1,132.7** [1,118.3, 1,190.9] | 1.011 |
| a node's mimalloc | partitions, largest page | 1,124.8 [1,081.3, 1,157.6] | 1,076.8 [1,071.1, 1,086.3] | 0.957 |
| the system's malloc | partitions, largest page | 1,127.7 [1,117.0, 1,135.9] | 1,115.3 [1,108.4, 1,129.8] | 0.989 |

Every range overlapped.

- **The gap O232 was filed for is gone on today's tree.** Side A's partitions at the largest page cost 0.967 times its
  rows on stock mimalloc, 0.971 at a node's setting and 0.966 on the system's malloc. O206's side B had 1.034.
  - Between O206 (`41533423`) and today the scan in partitions fell 96 ns a row and the scan in rows 19.
  - Which change did it is not placed. Since O212 the parts are read by their polls' wall, so the parts of the two
    records are not like for like; the shard's total is.
- **The candidate moved nothing measurable.** It removes about 29,000 allocations a run. Even so, side B's loop steps at
  the largest page were 445.8 ns a row against side A's 445.1, and no figure of the target way was disjoint on any
  allocator.
- **Every run on both sides took the same pages and bytes.** The shard's minor faults stayed near none in every resident
  kibibyte way.

## The predictions, held or missed

1. **Resident, a kibibyte, partitions at the largest page, 0.965 to 0.985 times A, disjoint: missed.** It was 1.011,
   overlapping, and its loop steps did not fall (445.1 to 445.8). The prediction was set by O206's gap, which today's
   side A no longer has. Against rows, side B was 0.978, under the predicted 0.99 to 1.01.
2. **Its minor faults stay near none: held.**
3. **The default page within side A's ranges: held.** 1.011, overlapping.
4. **64 B in partitions within side A's ranges: held** on every allocator.
5. **Every way in rows, and every archived way, within side A's ranges: held on stock mimalloc and the system's malloc;
   missed once at a node's setting.** The resident 64 B scan in rows ran 1.011, disjoint.
6. **The same pages, rows and bytes: held.**
7. **Wall time a little shorter for the target way: missed.** 1.013 on stock mimalloc, overlapping.
8. **A node's setting and the system's malloc the same way, by less: missed in kind.** They went 0.957 and 0.989, both
   overlapping, while stock mimalloc went 1.011.
9. **The unit test failing on side A and passing on side B: held.**

## The rule, judged

1. **Clause 1 failed.** On stock mimalloc, side B's median (1,132.7) was under the top of its rows' range (1,160.9), but
   it was not lower than side A's.
2. **Clause 2 held on stock mimalloc and on the system's malloc, and failed by its letter on one figure at a node's
   setting.** The resident 64 B scan in rows, a path the candidate does not touch, ran 1.011, 810.0 [805.2, 813.9] to
   819.1 [815.5, 823.3].

## What was decided

The result went to the user, who decided (2026-12-24) **not to apply the candidate**. Its code and unit test were
reverted, and the harness's faults column kept.

- **O232's criterion is met by today's tree as it stands.** On stock mimalloc a resident kibibyte scan in partitions at
  the largest page costs its shard no more than the same scan in rows: 1,120.4 against rows' range up to 1,256.5, and
  under rows' median of 1,158.1.
- **The overflow is recorded as an optimization deliberately not taken.** A largest page of kibibyte copies makes about
  558 a page afresh, at no measured cost.

## Still open

- **A copy past 2 KiB never goes back to the room.** `LAID_ROOT_MOST` lets such a copy lie as a part of its own, a
  buffer of the heap's (`StepCopy::into_vec`). So a page of larger resident partitions makes every copy afresh.
  Argued from the source, not measured: the harness's rows are 64 B and a kibibyte.
- **What closed O206's gap** between `41533423` and `b7609c7c` is not placed.
