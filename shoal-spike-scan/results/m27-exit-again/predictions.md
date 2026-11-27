# M27's exit again: the predictions

Written 2026-11-27, before any of the run's legs, from M27's exit (`docs/src/future-work/scans/m27-exit.md`, run
2026-11-22, its predictions in `../m27-exit/predictions.md`) and the fixes made since:

- [Resolved #445](../../../docs/src/appendix/resolved/scan-map-reads-paced-by-their-device.md): a scan's map reads paced
  by their map's device.
- [Resolved #446](../../../docs/src/appendix/resolved/scans-served-in-turn.md) and
  [Resolved #463](../../../docs/src/appendix/resolved/scan-turn-after-asking-again.md): one principal's scans served in
  turn.
- [Resolved #448](../../../docs/src/appendix/resolved/order-index-merges-a-level-at-once.md): an order index's merges, a
  level at once.
- [Resolved #449](../../../docs/src/appendix/resolved/scan-cost-taught-by-device-bytes.md): a scan read charged and taught
  the blocks it reads, at least 4 KiB each, and the index's reads among them.
- [Resolved #450](../../../docs/src/appendix/resolved/ordered-index-steps-counted.md): an ordered page of entries counted,
  and its index's steps timed.
- [Resolved #451](../../../docs/src/appendix/resolved/ordered-pages-recorded-by-tablet.md): the bench records an ordered
  read's pages by tablet.
- [Resolved #455](../../../docs/src/appendix/resolved/ordered-chunks-placed-apart.md),
  [#461](../../../docs/src/appendix/resolved/ordered-entries-handed-out-in-place.md) and
  [#462](../../../docs/src/appendix/resolved/ordered-range-copy-held-to-its-answer.md): an ordered page's steps.
- [O197](../../../docs/src/appendix/optimizations.md#o197-an-ordered-page-of-whole-rows-walks-each-partition-alone): a
  step of an ordered page's partitions is one walk.
- [Resolved #441](../../../docs/src/appendix/resolved/key-named-beside-its-identity.md): a declared table's queries name
  their keys beside their identities.

Each prediction is judged on the medians over the rounds, against the ranges written here, in
`docs/src/future-work/scans/m27-exit-again.md`. They are numbered as the first run's are, so each sits beside the
prediction it was judged against then; 16 is new, and is the node's fourth criterion.

**The run differs from the first in one way that is not a fix**: titan and hyperion boot 7.0.0-44 since X44
(2026-11-27), where the first run's ran 7.0.0-34. europa is on 7.0.0-38 for both.

## X21's legs in process, europa and titan

These use the sides `placed`, `off` and `on`, the allocator's lab settings and the first run's rounds: eight of
`insert100` and `insert256`, four of `rw50`, `update100` and the timed leg.

Resolved #441 adds a key's encoding and a comparison to every declared get and apply. That falls on `off` and `on`
alike, since both declare their order. So the index's part, `on` against `off`, should not move by it. `on` against
`placed`, which declares none, carries it.

1. **The p99 clause holds on the index's part on every arm on both hosts, titan's `rw50` get p99 among them.** The
   clause: `on` within `max(1.10 x off, off + 0.1 ms)`, the ranges overlapping.
   - Titan's get p99 missed by its ranges alone the first time, disjoint by 8 µs. This is the least certain of the
     run's predictions.
   - Resolved #448's merges, several at once, each still give the core up every step.
2. **The saturation clause holds on the index's part on both hosts.** `on`'s inserts a second at depth 256 are at
   least 0.90 of `off`'s: europa 0.88 to 0.98, titan 0.97 to 1.03.
   - Europa's first run was 0.907, the closest to its bound of any figure.
3. **The step clause holds on every arm on both hosts.**
   - No poll of the index's commits, its merges or a merge's following runs past the longer of 100 µs and the longer
     control's longest stretch over the arm's rounds.
   - No poll past 100 µs names the following as its phase.
   - A merge's polls are timed by its own task's phase, since merges of several levels now poll in turn on one
     thread.
4. **`on` against `placed` is W8's placement plus the index, recorded**, at depth 256: europa's `on` 0.82 to 0.93 of
   `placed`'s inserts a second, titan's 0.95 to 1.02.
   - These are a little under the first run's 0.863 and 1.006, by #441's cost to the declared sides.
5. **An entry's index work at apply** (the timed leg) is 1.0 to 1.8 µs on europa and 2.0 to 3.5 µs on titan. The first
   run measured 1,197 and 2,471 ns.
6. **A write's job cpu, `on` against `off`, is within 1.25 on both hosts.**
7. **Rule 2 is met on neither host's disk.**
   - **Whole rows, one in flight:** O197 reads a step of a page's partitions as one walk, its records in one wave,
     and Resolved #449 charges a read by the blocks it reads. A page of whole rows on a disk, day-major, should
     read 20 to 100 partitions a second, where the first run read 14 and 12 and X21's rule 2 asked 250 to 500. On
     the SSD layouts: europa 8,000 to 30,000 a second (2,765 the first time), titan 1,000 to 5,000 (476).
   - **Entries, from the index alone:**
     - *Disk layouts:* each index page is a read Resolved #449 now charges and teaches at 4 KiB, so these read 100 to
       400 entries a second, where the first run read 83 and 123.
     - *Titan's SSD layout:* 6,000 to 30,000 (5,742).
     - *Europa's SSD layout:* 40,000 to 120,000 (54,370).
     - *Mixed layouts:* the index lies on the SSD, whose reads taught it nothing before and teach it now. They fall
       to 50,000 to 200,000 on europa (290,170 and 345,687) and 4,000 to 20,000 on titan (47,713 and 64,014).
   - Rule 2's entries of at least 30,000 a second on every layout therefore miss on every disk layout and on titan's
     every layout.

## The side cluster, M23's hosts

This is the reference cell (`rw50`) alone and beside an ordered read of every stream of `Series` in turn, after a
restart, and then the ordered kind alone.

8. **W7's read clause holds beside an ordered read of entries**, the read p99 within 0.95 to 1.05 times its before.
   - The index's reads are now paced as scan reads (#449), so the read hands out its entries more slowly than the
     first run's unpaced 133,186 a second: 40,000 to 140,000, the whole read 30 to 110 s.
9. **W7's insert clause holds beside it.**
10. **Beside an ordered read of whole rows, both W7 clauses hold** (the node's second criterion).
    - The first run's read p99 was 1.67 times its before, in the read's first minutes, while each device's cost a
      byte climbed from reads of one small record each.
    - A read now teaches its device the 4 KiB blocks it touches, so a cost is learned within a few hundred reads, and
      O197 reads a step's records together.
11. **No `Resident` eviction pass in a capture with an ordered read.**
12. **Every ordered read of entries hands out every stream's every sequence once.**
    - The read of whole rows hands out 700 to 3,500 rows a second beside the cell (210 the first time).
    - At those rates it is still cut at the event's bound of 1,200 s, so it misses the prediction as the first run's
      did, its rows in order and none refused.
13. **Alone, ordered scans read as fast after a read of whole rows as after a restart** (the node's third criterion).
    - Measure: `alone`'s entries and rows a second within 0.80 to 1.25 of `fresh`'s.
    - Entries: 30,000 to 150,000 a second each, now paced; the first run read 429 and 284,585.
    - Whole rows: 2,000 to 10,000 a second each (2.13 and 1,315).
    - `fresh`'s rows above the first run's 1,315 is the node's fifth criterion.
14. **No scan step past 100 µs on its own cpu in a capture with an ordered read**, of any kind, the index's steps among
    them now that #450 counts them.
    - By the wall the first run's prediction is missed again, by the Zen1 hosts' preempted captures (M23's residual,
      item 353): 1 to 15 a capture, at most 1 a 10,000 steps.
16. **No device's scans are busy past their share in an ordered read's first minutes** (the node's fourth criterion).
    - Measure: each member's scan busy time, from its own figures a second, at most 80 ms a second over the read's
      first 120 s and over the 180 s after them. That is the share of 75 ms and one second's burst of its bucket.
    - It holds beside entries and beside whole rows; the first run's titan was at 272 to 377 in the first 120 s.

## Titan's A/B of the reference cell

15. **The reference cell at the first exit's build (`eb629510`) and at this run's differs by no disjoint range on any
    arm.** The arms are `macro/grid/unsorted/r50/1024`, `macro/grid/unsorted/r100/1024` and `macro/get_ephemeral`, eight
    rounds, the first side alternating. An undeclared table's key names are `()` (Resolved #441), and none of the other
    fixes touches an undeclared get or write.
