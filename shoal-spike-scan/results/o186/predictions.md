# O186's A/B: an aggregate's walk past `WALK_MAX_LIMIT` partitions

Written 2026-12-02, before any run of the measurement in release and before the candidate was built.

[O186](../../../docs/src/appendix/optimizations.md#o186-an-aggregates-walk-past-walk_max_limit-partitions) was filed
from F156's plan review: a walk hands a page at most `WALK_MAX_LIMIT` partitions, 10,000, a bound sized for rows
handed out, so an aggregate over small partitions ends each walk there and reads on in another walk of the same page,
planning its map's view again.

Reading the code before this A/B found two things the entry did not say:

- **The limit rarely binds.** A page sizes each of its walks by `ScanAsk::read_chunk`, the fewer of its answer bytes
  and its work left. An aggregate's page never adds to its answer's bytes, so every walk of it is held to the 1 MiB
  default answer bound, which it never fills. A walk meets 10,000 partitions first only for partitions that stand in
  its bound at under about 105 bytes. It also needs a tablet holding more than 10,000 of them in the page's range.
  O185's harness reads about 49 sales a tablet, a walk each, and the lab's `Big` about 730. The cap is filed as
  [O204](../../../docs/src/appendix/optimizations.md#o204-an-aggregates-walk-sized-by-its-work-not-its-answer).
- **A larger limit lengthens the capture's hold of its loop.** A walk's capture takes up to its limit of resident
  keys in one step. O185's figures put that at about 6.4 µs for some 49 partitions, so about a millisecond at
  10,000, against the 100 µs step clause.

So the candidate (side B, on the lab branch `lab/o186-candidate`, never merged) has an aggregate's walk ask up to
65,536 partitions, while its capture still takes at most 10,000 resident keys. A tablet dense with resident keys walks
as it did; only archived partitions run on to the walk's 1 MiB. Side A is the commit before, with the same harness.

**The decision rule, decided with the user before either side ran:** the candidate is applied only if an aggregate of
small partitions is faster than side A, the ranges disjoint, with no more captures past 100 µs. Otherwise O186 is
recorded as measured and not taken.

## In process

`what_a_count_of_small_partitions_costs` (`shoal/tests/scan_aggregates.rs`, ignored) writes 400,000 ticks, an
unsorted row of a `u64` key and a `u32`, into tablets 0 to 3, about 100,000 a tablet. It reads them resident, then
archived after a restart at `memory = 1` once eviction has let every tick go. Each state is read three ways: a scan
handing every tick out (the control), a count alone and a sum of every tick. For each way it prints the median of
three runs, and a run's pages, walks of a tablet, why each walk ended, captures, their mean cpu, those past 100 µs,
archive reads and map reads.

It runs on europa in release: two shards on cpus 8 and 9 (`SHOAL_AGGREGATE_EXCLUDE_CORES=0,...,7`), the client on 12
to 14, storage on the Optane and the tmdb node stopped. There are four rounds a side, in the order A B B A B A A B.

A tick's archived record is expected to stand in a walk's bound at a few dozen bytes. So side A's walks of 10,000
take about half a megabyte each, and side B's run on to the 1 MiB answer cap, about twice as many partitions.

1. **The archived count takes fewer walks a page on side B**, about 4 or 5 against side A's 8 or 9. Side A's walks
   end at their bound of partitions and side B's at their bytes. Its pages stay as many, each held to its 4 MiB of
   work.
2. **The archived count's time moves a few percent at most, likely not disjoint.** About 22 fewer walks a run, each
   a message to its loop, an admission, a draw, a capture and a view's plan, against some 400,000 partitions counted
   at about three million a second (O185's rate) is a small fraction of the run. Expected within 3% of side A,
   probably overlapping. **So the decision rule is expected to leave O186 measured and not taken.**
3. **The archived sum takes fewer walks a page too, and the same time.** Its walks are bounded as the count's, and
   its time is its records' reads at the scan class's pace.
4. **The resident ways take as many walks as side A's, each ended at its bound of partitions.** On side B the capture
   still takes 10,000 keys and its walk ends at the last of them. Their time is within side A's range, and their
   captures past 100 µs are as many, about one for each full capture.
5. **The rows control is unchanged both states**, a page in rows held to its 1,000 rows as before.
6. **Every total is every tick**, counted once and summed to the client's own, as the benchmark asserts.

No lab leg: `Big`'s tablets hold about 730 partitions, so no walk of it meets the limit, and neither side differs
there.
