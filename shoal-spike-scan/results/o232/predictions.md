# O232's predictions, written before the candidate is built

## What was asked

[O232](../../../docs/src/appendix/optimizations.md#o232-a-resident-kibibyte-scan-in-partitions-at-the-largest-page-still-costs-its-encode-steps-more-than-in-rows):
since O206 a resident scan of one kibibyte row a partition, in partitions at the largest page, costs its shard 1.034
times the same scan in rows on stock mimalloc (1,216.5 ns a row against 1,177.0), its loop steps 51 ns a row more than
rows' and 36 more than its own at a page's default bounds.

## The count (side A, `41f08e92`)

One run of the harness on stock mimalloc, `o232-copies.bt` counting the copies its shard made afresh: each
`mi_malloc_aligned` of 1,280 bytes at 16 on cpu 8, a kibibyte copy's class's room
([run-count.sh](run-count.sh), `../shoal-benchmarks/shoal-spike-scan/results/o232/count/`). The uprobe costs every
allocation a trap, so the run's timings are not read.

| Resident, a kibibyte | Pages | Rows a page | Copies made afresh, runs 2 and 3 | A page |
| --- | ---: | ---: | ---: | ---: |
| Rows, largest page | 52 | 3,846 | 0 and 846 | 0 to 16 |
| Partitions, default page | 205 | 976 | 0 and 0 | 0 |
| Partitions, largest page | 52 | 3,846 | 29,019 and 29,011 | 558 |

A largest page's 3,846 copies want 4.9 MB of room in their class of 1,280 bytes; a thread keeps 4 MiB, 3,276 of them,
so about 570 a page are freed as the body lays them and made afresh by the next page's steps. A default page's 976 fit.
`a_largest_page_of_copies_goes_back_to_its_room` says the same on the tree before: 3,276 of a page's 3,912 copies of
1,025 bytes kept (`unit-before.txt`). The shard's minor faults in those two runs were 3 and 0: the cost is mimalloc's
slow paths and cold room for about one copy in seven, not faults.

## The candidate

[`STEP_COPIES_KEPT_BYTES`](code:shoal-core/src/server/tables/walk/serializer.rs::STEP_COPIES_KEPT_BYTES) (`walk/serializer.rs`) becomes a page's largest answer at the room its copies' classes give
them, a quarter past it: `SCAN_MAX_ANSWER_BYTES + SCAN_MAX_ANSWER_BYTES / CLASSES_A_DOUBLING`, 5 MiB. Every root a body
lays is at most 2 KiB ([`LAID_ROOT_MOST`](code:shoal-core/src/server/tables/walk/body.rs::LAID_ROOT_MOST)) behind a head of 32 bytes, so no largest page's laid copies need more: at most
5.01 MB, a page of 1,025 byte copies, under both the answer's bound and the rows' (10,000). [`KEPT_ROOTS_BYTES`](code:shoal-core/src/server/tables/walk/kept_roots.rs::KEPT_ROOTS_BYTES)
(`walk/kept_roots.rs`), which was the same constant, keeps its 4 MiB as O230 measured it. A thread keeps at most 1 MiB
more, only once a scan's largest pages have used it.

## The decision rule (set with the user, 2026-12-24, before either side ran)

Both sides are built at one codegen unit, side A at `41f08e92` (the harness) and side B the candidate. They run four
rounds a side, A B B A B A A B, each round on three allocators in turn, the order rotating by round: stock mimalloc,
mimalloc at a node's setting (`MIMALLOC_PURGE_DELAY=100 MIMALLOC_GENERIC_COLLECT=1000000 MIMALLOC_PURGE_BUDGET=50`), and
the system's malloc. A round's figure is its median run of three by the shard's cpu. The candidate is applied only if
both hold:

1. On stock mimalloc, a resident kibibyte scan in partitions at the largest page costs its shard a row, side B's median,
   no more than the top of side B's range for the same scan in rows; and less than side A's, the ranges disjoint.
2. No way is slower than side A beyond its ranges, rows or partitions, resident or archived, by its shard's cpu a row
   or its wall time, on any of the three allocators.

A result the rule does not decide goes to the user before anything is applied. If clause 1 fails with the room holding
every copy, side B's loop steps are profiled and what is left is filed.

## What each way is expected to do, B against A, on stock mimalloc

1. **Resident, a kibibyte, partitions at the largest page: 0.965 to 0.985 times, disjoint.** Its loop steps fall 25 to
   45 ns a row, to within 10 of its default page's; what lies outside the counted parts falls a few ns (the body's
   frees of the copies the room refused). Against rows at the largest page, side B's median 0.99 to 1.01, at or under
   the top of rows' range.
2. **Its minor faults stay near none**, as in the count.
3. **Resident, a kibibyte, partitions at a page's default bounds: within side A's ranges.** Its copies fit either way.
4. **Resident, 64 B, in partitions at either page: within side A's ranges.** A largest page's ~9,500 copies want about
   1.5 MB of room (176 bytes a row in its answer, a copy's class 160), which fits either way.
5. **Every way in rows, and every archived way: within side A's ranges.** Nothing they do changes; an archived
   partition is a read record, never a step's copy.
6. **The same pages, rows and bytes on both sides.**
7. **Wall time:** the resident kibibyte largest page a little shorter, overlapping or disjoint; every other way the same.
8. **At a node's mimalloc setting and on the system's malloc**, the same way, by less on the system's malloc, whose
   gap to rows O206 measured at 0.997.
9. **The unit test** `a_largest_page_of_copies_goes_back_to_its_room` fails on side A (3,276 of 3,912 kept) and
   passes on side B at 64, 1,025, 1,075 and 2,048 bytes.
