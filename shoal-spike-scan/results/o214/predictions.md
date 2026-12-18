# O214's predictions, before any round

Written 2026-12-18 at `cff99370`, before `inproc.sh` ran anything. The runs are `what_a_merge_holds` in process on
europa, O192's harness (`inproc.sh`, `SIDES=on,mapheld`, depths 32 and 256, eight rounds, a 10 s warmup and a 30 s
window), read by `inproc-report.py` against `mapheld`.

- **`on`** is the tree as built: a flush takes what it wrote out of the delta 64 entries a step, and every run is paged
  (a standalone node), its directory and filter written a 64 KiB block a step, built from its writer.
- **`mapheld`** is the same binary with `faults::hold_map_commit_steps`: the delta taken out in one loop, every run
  written whole and read back with `Run::open`, as at `86a58ca8`. The rest of the merge is stepped as on `on`, so
  `mapheld` should be O192's `on500` again (`../o192/inproc-goals-report.md`): settle polls past 1 ms 163 in eight
  runs at 32 and 731 at 256, the longest 2,242 and 2,654 µs.

A long-item poll is a poll past 1 ms of its own cpu whose longest item, the wall between two of its steps, passed the
merge queue's goal (500 µs): one item held it, not a late timer (O215).

## Predictions

1. **The acceptance.** On `on`, no settle poll past 1 ms is one item's: `past_1ms_long_item` is 0 in every run at
   both depths.
2. **`mapheld` reproduces O192.** Its settle polls past 1 ms are 15 to 30 a run at 32 and 70 to 110 at 256 (medians),
   its longest settle poll 1.5 to 3.5 ms.
3. **Most of `mapheld`'s are one item's.** At both depths at least three quarters of its settle polls past 1 ms are
   long-item polls, and its longest settle item passes 1 ms.
4. **The delta's take-out is most of it.** `mapheld`'s long-item settle polls number about one a flush; the footers
   at this scale are small (a flush's run of 16,384 entries has a filter of 20 KiB), so only a merge into a run of
   hundreds of thousands of entries holds a footer past 1 ms. Not separable by these figures alone: judged by `on`'s
   count against `mapheld`'s, since both are taken out on `on`.
5. **What `on` leaves are late timers.** `on`'s settle polls past 1 ms fall to at most a quarter of `mapheld`'s
   (medians), each with its longest item under the goal, and `on`'s longest settle item stays under 1 ms in every
   run. The risk to 1 and 5: the manifest's save, which serializes the map's counters (every tablet's bytes,
   partitions and chains, and every archive's live bytes) in one poll, unstepped by O214; if a long item is left it is
   likely there.
6. **Nothing is paid.** Inserts a second and a merge job's wall on `on` within 5% of `mapheld`'s medians, the ranges
   overlapping; insert p99 and p99.9 the same, the ranges overlapping (the settle phase is a small share of a merge's
   polls past 1 ms at 256, where the read and the writes keep theirs).
