# X21: predictions

Written 2026-11-19, before any run, on ScanSupport at 211a7729, with the plan approved the same day. Nothing below
was measured when it was written: the simulation's figures are the Zipf weights' closed forms, and every build
figure is a guess from what the lab has measured before. Each is judged on
[the record](../../../docs/src/future-work/scans/declared-order-priced.md) once the runs are in.

## The rules

Written into the plan before any run, the third clause of the first added with the user the same day, once a review
of the plan found the p99 at depth 32 is the WAL's fsync, which an index costing a microsecond an apply cannot move:

1. **Writes**, which set [W12](../../../docs/src/future-work/scans/performance.md#the-budgets)'s declared-order line.
   A declared-order table with its index (`Ordered`, index on) against the same table placed by its whole key
   (`Placed`): its insert and get p99 at depth 32 within `max(1.10 × Placed, Placed + 0.1 ms)` at the median, the
   ranges overlapping; **and** its inserts a second at depth 256 within 10% of `Placed`'s, the ranges overlapping,
   with no loop step past 100 µs that `Placed` does not have. Either clause missed: the index's delta or its runs
   are redesigned before M27.
2. **Pages.** "Slow on disks": a non-covering ordered page of 100 archived partitions, its archives on a disk and
   laid out day-major, reads under 1,000 partitions a second, unpaced, one page in flight. Met: covering is the
   default for an order's fields.
3. **Skew.** "A group past its commit rate at spread one": the hottest group's write load is more than twice the
   mean's, `H > 2`, where the same table placed by its whole key holds every group at half its rate, judged at
   Zipf 1.1 over 100,000 placement values on the lab's 18 groups and on 50 nodes of 24 shards. Met: a default
   spread, or a refusal of a declaration without one, follows, and the smallest spread with `H ≤ 2` is named for
   each shape.

## The simulation

The hottest value's share of the writes is `1 / Σ k^-s` over the values; one value at spread one is one tablet and
so one group, which bounds `H` below by the groups times that share.

| Values | s | Hottest value | `H` at least, 18 groups | 72 groups | 1,200 groups |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1,000 | 0.9 | 9.5% | 1.7 | 6.8 | 114 |
| 1,000 | 1.1 | 17.9% | 3.2 | 12.9 | 215 |
| 1,000 | 1.3 | 28.5% | 5.1 | 20.5 | 342 |
| 100,000 | 0.9 | 4.5% | 0.8 | 3.2 | 54 |
| 100,000 | 1.1 | 13.5% | 2.4 | 9.7 | 162 |
| 100,000 | 1.3 | 26.1% | 4.7 | 18.8 | 314 |
| 1,000,000 | 0.9 | 3.3% | 0.6 | 2.4 | 40 |
| 1,000,000 | 1.1 | 12.4% | 2.2 | 8.9 | 149 |
| 1,000,000 | 1.3 | 25.8% | 4.6 | 18.6 | 309 |

1. **Rule 3 is met at spread one on both shapes it is judged on**: `H` about 3.3 on the lab's 18 groups (the hottest
   value's 2.4 and the rest about the mean) and about 160 on 1,200.
2. **Uniform values hold `H` under 1.1** at 100,000 values or more on 18 and 72 groups, and under 1.3 at 1,000 on 18;
   1,000 uniform values over 1,200 groups leave most groups with one value or none, `H` near 6.
3. **The smallest spread with `H ≤ 2`** at Zipf 1.1 over 100,000 values: 4 to 8 on the lab, 32 to 64 at 12 × 6, and
   256 to 512 at 50 × 24, past W8's 64 and past the spike's original sweep. A spread's buckets placed by hash
   collide in groups; evenly spaced buckets need about half as many.
4. **Leader load is worse than group load on the lab** (3 leaders, one taking the hottest value's whole group) and
   **member load at three copies is flat**: on three nodes every member holds every group.
5. **Writes in time order gain nothing from spread**: a value's current writes share one encoding and so one bucket,
   so `H` stays at its spread-one value however many buckets a value has.

## The build

On a cluster of one in process, europa (its Optane, its disk) and titan (its 970 EVO, its disk), the 1 KiB rows of
the reference cell.

6. **An entry costs its apply 0.3 to 1.5 µs of the shard's own cpu** on a Zen1 host, its encoding and a `BTreeMap`
   insert of a 14 byte key, a quarter of that on europa.
7. **Rule 1's p99 clause holds** on every host: the p99 at depth 32 is the WAL's fsync.
8. **Rule 1's saturation clause holds**: at depth 256 a write's cpu on its shard is tens of microseconds, so an
   index costing a microsecond an insert costs 2 to 5% of inserts a second.
9. **A job's commit costs 1 to 5 ms** for a 40 MiB segment's 36,000 entries (a run of about 1.5 MB written and
   synced), under 5% of the job, and **a merge of runs holds no loop step past 100 µs** if it yields between pages
   as the archive map's does; one that does not would miss rule 1's last clause on its largest merges.
10. **An overwrite of a covered field rewrites its entry**: about 40 bytes of run a write against the row's 1.1 KiB,
    and a blind upsert for every insert over a partition that is not resident, so W8's "a write to an existing
    partition costs nothing more" holds only for a resident partition whose covered fields are unchanged.
11. **The collision probe** finds a new key's absence in the filters alone about 99 times in 100, and an overwrite
    of an archived key needs an index page it does not hold most of the time: at apply, a park on a load.
12. **A covering page of 100 entries** takes 20 to 100 µs resident and the same archived on an SSD (its index pages
    cached after the first), one or two index page reads cold; over 100,000 entries a second one page in flight.
13. **A non-covering page of archived partitions, one read a partition**, reads 30,000 to 80,000 partitions a second
    on the Optane and 10,000 to 30,000 on a 970 EVO at sixteen reads in flight; **on a disk, day-major, 100 to 400**:
    rule 2 is met, and covering becomes the default.
14. **Planned reads buy little day-major and much sensor-major**: under 1.5 partitions a device read day-major, ten or
    more sensor-major, where a sensor's days lie together.
15. **The same days named as keys** in one get cost about what a non-covering ordered page does on an SSD on
    `Ordered` (one shard) and are faster on `Placed` (every shard reads its share at once), and both are as slow on a
    disk: a get gives no order and no bounds, an ordered page both.

## The cluster

16. **On the side cluster the index moves no p99 past rule 1 and no saturated rate past 10%**, its cost hidden under
    replication's round trips.

If 7, 8 and 9 hold, rule 1 holds and the delta and runs stand as W8 drew them; if 13 holds on a disk, covering is the
default; and by 1 and 3, a declaration without a spread sized to its cluster is the question Q40 brings the user.
