# O196 on the lab: predictions

Written on 2026-11-21, before any run of the O196 lab branch (`m27-index-lab-o196`, `66901ce2`: F162's lab branch
with O196's planned steps cherry-picked and its phase marks kept). The run is X21's writes and mixes legs in process
on europa and titan, as the third run of [M27's first step on the lab](../../../../docs/src/future-work/scans/m27-index-lab.md)
ran them, with the allocator's lab settings: its collection at its ceiling and its purge off on every side. Every
figure is set beside that third run's (`../purge-off`).

What they rest on: F162's timing in process, with a control task polled beside it, before and after O196.

| Figure | europa before | europa after | titan before | titan after |
| --- | --- | --- | --- | --- |
| A poll's median, µs | 21.1 to 21.2 | 19.3 to 19.6 | 22.0 to 22.2 | 18.6 to 18.8 |
| A poll's 99th percentile, µs | 23.2 to 23.6 | 20.8 to 21.0 | 26.6 to 27.2 | 21.3 to 21.6 |
| A poll's 99.9th percentile, µs | 27.0 to 28.7 | 23.4 to 24.8 | 34 to 39 | 28.3 to 31.4 |
| Polls past 25 µs a run | 23 to 38 | 4 to 9 | 1,015 to 1,485 | 61 to 74 |
| The control's 99th percentile, µs | 23.3 to 23.7 | | 20.1 to 25.6 | |
| A merge's cpu an entry rewritten, ns | 117 to 148 | 134 to 149 | 310 to 325 | 331 to 338 |

The planned steps take nothing from the host's stall: a poll it lands on still holds 20 µs and the stall. They take
the index's own few microseconds past its step, which a stall landed on top of.

1. **The step clause holds on every arm of both hosts**, the index's longest poll over an arm's rounds within 100 µs or
   the control's longest over the same rounds. Europa's `insert100`, which missed by 10 µs (114 against 104), comes
   in at or under its control's.
2. **Fewer index polls pass 100 µs**: europa's `insert100` 6 of 126,635 falls to 3 or fewer, its `insert256` 35 of
   490,234 to 15 or fewer, and titan's `insert256` 2 of 98,763 to 1 or none.
3. **The longest commit poll a round falls**, at the median of the rounds, by 3 to 10 µs on europa's `insert256` (111
   in the third run) and by 5 to 15 µs on titan's (91).
4. **The index's polls are more**, by 15 to 35% on every arm that commits, for the same entries.
5. **The index's part of a job's cpu a write at depth 256**, `on` less `off`, is 376 to 414 ns on europa and 582 to
   640 on titan: no more than the third run's and 10%, the acceptance's bound.
6. **The p99 and the saturation clauses hold on the index's part as they did**: `on` within
   `max(1.10 × off, off + 0.1 ms)` on every arm, and `on`'s inserts a second at depth 256 0.94 or more of `off`'s on
   europa and 0.97 or more on titan.
