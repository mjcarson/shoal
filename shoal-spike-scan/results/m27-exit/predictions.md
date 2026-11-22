# M27's exit: the predictions

Written 2026-11-22, before any of the exit's runs, from M27's first step's lab record
(`docs/src/future-work/scans/m27-index-lab.md`: its third run and O196's), X21's record
(`docs/src/future-work/scans/declared-order-priced.md`) and M23 to M26's exits. Each is judged in
`docs/src/future-work/scans/m27-exit.md` on the medians over the rounds, against the ranges written here.

What differs from the first step, which these lean on: the index is wired to its table by the product, not the lab
branch's hooks; an insert is judged against what its copy holds before its entry is put
([F164](../../../docs/src/features/order-index-at-apply.md)); every merge puts its partitions' entries again and
removes its deleted partitions' at its generation before its archives are seen, and reads the old copy of every
partition it deletes ([Resolved #436](../../../docs/src/appendix/resolved/order-index-follows-its-merges.md)); and an
ordered page is the product's, asked through the client's ordered scan over loopback, not the lab's call into a shard.

## X21's legs in process, europa and titan

Sides `placed`, `off` and `on`, the allocator's lab settings (O194's collection at its ceiling, O195's purge off),
the ALU and memory controls on every shard, rule 1 judged on the index's part, `on` against `off`.

1. **The p99 clause holds on the index's part on every arm on both hosts**: the insert p99, and the get p99 on `rw50`,
   at depth 32, `on` within `max(1.10 x off, off + 0.1 ms)`, the ranges overlapping. The first step held it on its
   lab hooks; the product's judgment adds a resident lookup and a filter probe an insert.
2. **The saturation clause holds on the index's part on both hosts**: `on`'s inserts a second at depth 256 at least
   0.90 of `off`'s. The first step's `on` was 0.95 of `off` on europa.
3. **The step clause holds on every arm on both hosts**: no poll of the index's commits, its merges or a merge's
   following of its partitions past the longer of 100 us and the longer control's longest stretch over the arm's
   rounds; and no poll past 100 us names the following as its phase, since it gives the core up every 20 us.
4. **`on` against `placed` is W8's placement plus the index, recorded**: europa's `on` 0.86 to 0.95 of `placed`'s
   inserts a second at depth 256, titan's 0.93 to 1.02.
5. **An entry's index work at apply** (the timed leg) is 0.8 to 1.8 us on europa and 1.8 to 3.5 us on titan, where
   F162's lab timed 1,077 and 2,334 ns.
6. **A write's job cpu, `on` against `off`, is within 1.25 on both hosts**, the following's second put of each
   merged partition among it.
7. **Rule 2 is met on both hosts**: an ordered read of 100 archived days of a sensor's whole rows on a disk, day-major,
   one in flight, reads 250 to 500 partitions a second, a disk's seek each as X21's 299 to 429; and its entries, from
   the index alone, at least 30,000 a second at one in flight on every layout, each ordered scan's start and its page
   over loopback among it.

## The side cluster, M23's hosts

The reference cell (`rw50`) alone and beside an ordered read of every stream of `Series` in turn, 64 streams of
65,536 sequences spread over four tablets a stream, after a restart; and the ordered kind alone.

8. **W7's read clause holds beside an ordered read of entries**, at the median.
9. **W7's insert clause holds beside it.**
10. **Beside an ordered read of whole rows, the insert clause holds and the read p99 is within 1.15 times its before**:
    a read of rows walks each partition from its archives on the 970 EVOs, as a scan of `Big` read them when M23's read
    clause came to 1.14 times.
11. **No `Resident` eviction pass in a capture with an ordered read.**
12. **Every ordered read hands out every stream's every sequence once**, 4,194,304 entries or rows.
13. **Alone, the cluster's ordered scans read at least 200,000 entries a second and 20,000 whole rows a second**, a
    whole row a walk of its partition ([O197](../../../docs/src/appendix/optimizations.md#o197-an-ordered-page-of-whole-rows-walks-each-partition-alone)).
14. **No scan step past 100 us in a capture with an ordered read.**

## Titan's A/B of the reference cell

15. **The reference cell before M27 (`d829d743`, the commit before `45901cbe` took it up) and at its exit's commit
    differs by no disjoint range on any arm**: an undeclared table pays a constant branch at each write.
