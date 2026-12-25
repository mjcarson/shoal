# An import's pace against 32 bundles in flight

Measured on 2026-12-25 on side clusters of titan, hyperion and europa (three nodes, a factor of three, znver1 builds, the `performance` governor),
driven from europa on cpus 12 to 14 and 28 to 30, the tmdb cluster stopped meanwhile. Six rounds a side, alternating (A B B A ...), after one load that is not
counted. `fast` keeps everything on NVMe, `disk` on each host's one hard disk.

- **Side A** is `5fe4f43b` with `side-a.patch`: 32 bundles of 100 rows in flight whatever a node says, as every import before it had.
- **Side B** is `05075ec7`: 800 rows at first, then what the cluster takes.
- **Narrow** rows are `MovieByKeyword`'s, 2,000,000 on NVMe and 300,000 on disks. **Wide** ones are `Movie`'s, about 1.7 KB, 400,000 and 100,000.

Medians, with the least and the most. A difference is a result only where the ranges are disjoint. Rows a second of an import that was stopped early are
those it had landed.

| Storage and rows | Side | Rounds | Rows a second | Seconds | Stopped early | Rows refused | Rows shed | Rows timed out | Most in flight |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| fast, narrow | A | 6 | 59,079 (55,735 to 64,356) | 33.9 (31.1 to 35.9) | 0 | 0 (0 to 0) | 0 (0 to 0) | 0 (0 to 0) | 3,200 (3,200 to 3,200) |
| fast, narrow | B | 6 | 64,919 (59,557 to 74,234) | 30.8 (26.9 to 33.6) | 0 | 0 (0 to 0) | 0 (0 to 0) | 0 (0 to 0) | 16,150 (12,800 to 62,500) |
| fast, wide | A | 6 | 24,364 (23,620 to 25,248) | 16.4 (15.8 to 16.9) | 0 | 0 (0 to 0) | 0 (0 to 0) | 0 (0 to 0) | 3,200 (3,200 to 3,200) |
| fast, wide | B | 6 | 25,020 (24,251 to 27,630) | 16.0 (14.5 to 16.5) | 0 | 0 (0 to 0) | 0 (0 to 0) | 0 (0 to 0) | 11,250 (6,400 to 25,600) |
| disk, narrow | A | 6 | 7,421 (6,184 to 8,453) | 40.4 (35.5 to 48.5) | 0 | 0 (0 to 0) | 0 (0 to 0) | 0 (0 to 0) | 3,200 (3,200 to 3,200) |
| disk, narrow | B | 6 | 38,047 (23,015 to 49,464) | 8.0 (6.1 to 13.0) | 0 | 0 (0 to 0) | 0 (0 to 0) | 0 (0 to 0) | 90,350 (25,600 to 98,600) |
| disk, wide | A | 6 | 796 (392 to 2,064) | 62.7 (40.8 to 98.9) | 5 | 510 (0 to 1,079) | 0 (0 to 0) | 1,777 (469 to 3,541) | 3,200 (3,200 to 3,200) |
| disk, wide | B | 6 | 936 (511 to 4,740) | 53.5 (21.1 to 114.0) | 4 | 1,002 (0 to 9,105) | 0 (0 to 0) | 1,727 (0 to 7,111) | 11,400 (9,500 to 12,800) |

- **fast, narrow**: B lands 1.10 times as many rows a second, the ranges overlapping.
- **fast, wide**: B lands 1.03 times as many rows a second, the ranges overlapping.
- **disk, narrow**: B lands 5.13 times as many rows a second, the ranges disjoint.
- **disk, wide**: B lands 1.18 times as many rows a second, the ranges overlapping.

- fast narrow counted COUNT(*) 2000000  of 2000000
- fast wide counted COUNT(*) 400000  of 400000
- disk narrow counted COUNT(*) 300000  of 300000
- disk wide counted COUNT(*) 100000  of 100000

## What it says

- **Narrow rows on disks: B is about five times as fast**, and the ranges are disjoint. A commit there is a flush that takes any number of rows, and 3,200 in flight
  fill it nowhere near.
- **On NVMe B is no slower.** Its medians are 1.10 and 1.03 times A's and the ranges overlap, so neither is shown to be faster.
- **Wide rows on disks show nothing of the pace.** The cluster stalls under either side
  ([item 513](../../../docs/src/appendix/known-issues.md)): of six imports each, A's stopped early five times and B's four. This arm also moves by the hour: the
  same side A stopped once in six in the run before.
- **No write was shed**, by either side, in any run here or before. What a slow disk does to a write is time it out. So these runs cannot show that B
  sheds fewer.

## Against the predictions

| Prediction | What came |
| --- | --- |
| 1. NVMe, narrow: B at least as fast, 1.0 to 1.5 times | 1.10, overlapping |
| 2. NVMe, wide: no difference | None shown |
| 3. Disks: B as fast as A within 5 percent | **Wrong.** Five times as fast with narrow rows, and nothing to be said of wide ones |
| 4. Disks: A sheds writes and B fewer | **Wrong.** Neither sheds any |
| 5. Neither sheds on NVMe | Right |

## What the runs before changed

The pace was measured and put right five times, the last being the one above. Every version's runs are kept beside it. These are not independent
tests of the last version: it was fitted to this lab.

| Side B | What the lab showed | What was changed |
| --- | --- | --- |
| `5fe4f43b` | 24,000 to 62,000 rows in flight on NVMe for a few percent | A smaller window is tried before a larger one (`4cf2dfca`, not run by itself) |
| `5fe4f43b` | Wide rows on disks: both counted imports stopped early, every write that timed out sent again beside the queue | Rows sent again wait for room in the window, and go first |
| `178ca72d` | Wide rows on disks 66 to 112 s against A's 42 to 74, two of four stopped early: halved for waits that were the disks' own | Half is tried, and kept only if as many rows land |
| `baba9343` | After a stall the window grew back from 100 rows by a quarter a round | It doubles to half of what it was |
| `225086c8` | Wide rows on disks 45 to 137 s against A's 31 to 76: chance shrank a small window | Under 3,200 rows it is not judged, unless a node shed some |
| `05075ec7` | The table above | |

Each round of a run made with `LOG=debug` is in its import's log. The wide rows on disks of the table were such runs, for both sides, and the others were not.

## Files

`predictions.md` was written before any run. `build.sh` makes the programs, `lab.sh` starts `runs.sh` in a unit that puts the hosts back through
`restore.sh`, and `report.py` makes the table. The runs themselves are in `../shoal-benchmarks/shoalctl/results/import-pace/`.
