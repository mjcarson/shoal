# What a count by group costs: the predictions

Written 2026-12-25, before any release build or lab round. The harness had run once, on jove in a debug build over 10,000 rows, to see that its totals hold.

[F175](../../../docs/src/features/grouped-aggregates.md) and [F178](../../../docs/src/features/group-by-several-fields.md) were built on jove and never
measured. Two A/Bs in process on titan, each side a release test binary at one codegen unit:

| Pair | A | B | Timing |
| --- | --- | --- | --- |
| F175 | `2dabdb1d` | `f0f6f190` | [`what_an_aggregate_costs_beside_a_scan_of_rows`](code:shoal/tests/scan_aggregates.rs::what_an_aggregate_costs_beside_a_scan_of_rows), the same file on both sides |
| F178 | `d416b23d` | `2a21af9d` | [`what_a_count_by_group_costs`](code:shoal/tests/scan_groups.rs::what_a_count_by_group_costs), the same patch on both sides |

**What reading the code expects.** A plain count reads no row, so F175 gives it a check or two a page alone. A plain sum gains one branch a row
([`take`](../../../shoal-core/src/server/tables/walk/aggregate.rs)), beside a row's validation and its offer of the core. A group by one field gains a branch a row from F178.
A group folds each row through a hash of its key, copying nothing for a group already met.

## Predictions

1. **F175's plain ways do not move**: count, sum of two fields, count of a filter and sorted count, resident and archived, each overlapping side A's range.
2. **F178's group by one field does not move**, by integers, strings or uuids, nor do its plain count and sum.
3. **A group by a field of few values costs at most 1.25 times a sum** of the same rows, by integers or strings.
4. **A group by a value to every two rows costs more than one by a few**, at least 1.5 times, and takes more pages, each ended by its groups' bytes.
5. **An exact distinct count of that field costs no more than the group by it**, and the estimate less than the exact one.
6. **Two fields of few values cost at most 1.25 times one of them.**
7. **Archived, every way that reads rows is held by its reads**, so a group is nearer a sum there than resident.

A difference is a result only when the sides' ranges are disjoint. The node's criterion is the first prediction's count and sum. If one is slower, disjointly, its pair
is run again whole before it is believed.
