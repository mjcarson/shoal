# O200: a sealed segment's hand-off, before and after, on the lab

[O200](../../../docs/src/appendix/optimizations.md#o200-a-segments-hand-off-finds-and-sorts-every-frame-on-the-loop-in-one-step)'s
before and after (2026-12-12): the cell alone on the `m23` side cluster (`CELL_ONLY=1`), eight side-rounds in the
order A B B A A B B A, each round a cluster bootstrapped fresh, the cell's first 100,000 rows preloaded, and `rw50`
and `read100` each warmed 100 s and measured 120 s. Every member's figures were read each second. Both sides are
`loop-profile` builds of `shoal-spike-scan` for znver1. It was run twice, B's step lowered between the runs:

- **A**, `c866ad9d` (O199's B, the tree before O200): a hand-off found, sorted and sent whole in the sweep that
  judged its segment, timed by its parts (O160's `sealed:*` and `sweep:*`).
- **B, the first run**, `51713db3`: the hand-off walked 4,096 index entries a step, each group to its last entry in
  the segment and in id order, the first step in the sweep that judged the segment and the rest from the loop's second
  inbox (`step:handoff`).
- **B, the second run**, `3bd312e7`: the same at 1,024 entries a step.

The hosts were titan and hyperion (Zen1, Ubuntu's 7.0.0-48) and europa (7.0.0-44), with the tmdb nodes and timers
held and the governors at `performance` by `m23-lab.sh`, and every host identical to its snapshot after each run. A
member hands about five segments in a 120 s window, so each hold kind is shown by its mean and by its top bucket, the
longest any one held the loop. Each mean is the median of a side's four rounds with their range, every shard of a
member summed; "disjoint" says whether the two sides' ranges are. A top bucket of 256 µs means every hold was under
256 µs. The data is in `../shoal-benchmarks` at `shoal-spike-scan/results/o200/lab-4096` and `lab-1024`.

```bash
L=$PWD/target/lab/o200
LAB=$L BUILD=$L/wt-b CELL_ONLY=1 AB_A=$PWD/target/lab/o199/wt-b AB_B=$L/wt-b AB_ORDER="A B B A A B B A" \
    OUT=../shoal-benchmarks/shoal-spike-scan/results/o200/lab-1024 sh shoal-spike-scan/results/m23-lab.sh start
python3 -I shoal-spike-scan/results/o200-report.py target/lab/o200/captures
python3 -I shoal-spike-scan/results/cell-ab-report.py ../shoal-benchmarks/shoal-spike-scan/results/o200/lab-1024/cell
```

## What it shows

- **A sealed segment no longer holds a Zen1 shard's loop for milliseconds.** In `rw50` A's hand-off held it 2,163 µs
  (titan) and 1,857 (hyperion) at the mean in one hold (`sealed:frames`), its top bucket 4,096 µs, and the sealing
  message whole (`message:WalSealed`) 2,238 and 1,919. With steps of 1,024 entries the sealing message holds it 73.5
  and 68.8 µs, its top bucket 256 µs, and each step of the hand-off past it 50.1 µs (titan) and 51.1 (hyperion) at the
  mean. On europa, where no segment is resolved at its seal and every hand-off ran in a sweep between messages
  (`sweep:frames`, top 2,048 µs), a step holds it 27.3 µs and none 128.
- **A step is about 50 ns an entry on Zen1.** Steps of 4,096 entries held the loop 178 µs (titan) and 171
  (hyperion) at the mean, 98 on europa; steps of 1,024, 50 and 51, and 27. The walk reads each entry's slot cold, a
  segment's entries having been written about 24 s before.
- **No step was ever past 512 µs in a measured window, and on europa none past 128 µs.** But on the Zen1 hosts some
  steps still pass a quarter of a millisecond: 11 of 160 (hyperion) and 19 of 160 (titan) at 4,096 entries, and 4 of
  640 and 3 of 640 at 1,024. **O200's target, every hand-off hold under 256 µs, is met on europa and not on the Zen1
  hosts.**
- **That tail is a cost a hand-off pays about once, not a cost an entry pays.** A step past its usual hold comes about
  once a hand-off whatever the step's size: 11 and 19 steps past 256 µs over 20 hand-offs each at 4,096 entries,
  whose steps took 175 µs at the mean, and 21 and 12 steps past 128 µs over 20 each at 1,024, whose steps took 50.
  Four times the steps a segment did not make four times the slow ones, so lowering the step again would not remove
  them. Its cause is **not established**. The likeliest is the hand-off's frame list: each table's list is sized
  fresh for each hand-off, about 1 MiB a segment (33,500 frames of 32 bytes), and mimalloc madvises its arenas for
  huge pages ([O157](../../../docs/src/appendix/optimizations.md#o157-a-nodes-heap-on-transparent-huge-pages)), so
  the frames a step pushes may fault in a 2 MiB page at once, as a merge's fresh memory did in
  [O218](../../../docs/src/appendix/optimizations.md#o218-a-shards-poll-faults-in-huge-pages-for-tens-of-milliseconds).
  It is filed as
  [O222](../../../docs/src/appendix/optimizations.md#o222-one-step-of-each-hand-off-holds-a-zen1-shards-loop-past-a-quarter-of-a-millisecond).
  *Since* (2026-12-21): [O222's attribution](../o222/report.md) established it, a zeroed 2 MiB page faulted in for
  the fresh list inside the step, and a list kept by the shard's thread took every step under 128 µs in the cell's
  measured windows.
- **`sweep:frames` past a quarter of a millisecond is at the hosts' floor.** It counts every sweep's hand-off part,
  about 190,000 a round, almost all of them nothing to do. One of hyperion's was in the 512 µs bucket and none of
  titan's past 256 µs; the sweep's judgment of its segments (`sweep:judge`), as many holds and under 5 µs at the
  mean, reached the 1,024 µs bucket on both Zen1 hosts on both sides.
- **The cell does not move.** Its read p99 and p999, its inserts and its rates are within each other's ranges on both
  arms: a hand-off comes about once in 24 s a node, so a read's tail behind one was rare.

## The cell

`cell-ab-report.py` over the second run's rounds, both sides `loop-profile` builds:

| figure | A median [range] | B median [range] | B/A | disjoint |
| --- | --- | --- | --- | --- |
| read100 read p999_ms | 0.549 [0.541, 0.662] | 0.539 [0.510, 0.588] | 0.982 | no |
| read100 read p99_ms | 0.396 [0.374, 0.506] | 0.381 [0.354, 0.425] | 0.961 | no |
| read100 read per_sec | 199723.812 [185764.650, 209541.875] | 210556.900 [206152.008, 216974.600] | 1.054 | no |
| rw50 insert p999_ms | 39.503 [38.623, 41.119] | 39.311 [39.071, 39.711] | 0.995 | no |
| rw50 insert p99_ms | 32.103 [31.007, 32.143] | 32.047 [31.839, 32.383] | 0.998 | no |
| rw50 insert per_sec | 1759.421 [1753.550, 1783.158] | 1758.500 [1740.367, 1769.183] | 0.999 | no |
| rw50 read p999_ms | 1.442 [1.432, 1.497] | 1.373 [1.358, 1.489] | 0.953 | no |
| rw50 read p99_ms | 0.831 [0.819, 0.842] | 0.794 [0.781, 0.887] | 0.956 | no |
| rw50 read per_sec | 1760.942 [1754.558, 1783.558] | 1759.488 [1742.483, 1770.267] | 0.999 | no |

The first run's are the same within their ranges: `rw50`'s read p999 1.447 ms against 1.409, its insert p999 39.1
against 38.9.

## The second run, 1,024 entries a step, by arm and member

`B's steps` counts the steps whose hold passed 128 and 256 µs, over the rounds, beside the segments they handed.

### read100/b1/none, each mean the median of a side's rounds with their range

#### europa (A 4 rounds, B 4)

| hold | A mean µs | B mean µs | B / A | disjoint | A top | B top | A holds | B holds |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| loop:sweep | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 1.008 | no | 128 µs | 128 µs | 119621194 | 128889380 |
| sweep:frames | 0.1 [0.1, 0.1] | 0.1 [0.1, 0.2] | 1.347 | no | 4 µs | 4 µs | 570 | 570 |
| sweep:send | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | - | no | 1 µs | 1 µs | 570 | 570 |
| sweep:judge | 3.8 [3.7, 3.9] | 3.7 [3.7, 3.9] | 0.992 | no | 8 µs | 16 µs | 570 | 570 |
| sweep:delete | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | - | no | 2 µs | 1 µs | 570 | 570 |

| frames handed, over the rounds | A segments | A frames | B segments | B frames |
| --- | --- | --- | --- | --- |
| count:sealed-frames | 0 | 0 | 0 | 0 |
| count:sweep-frames | 0 | 0 | 0 | 0 |
| count:handoff-frames | 0 | 0 | 0 | 0 |

get p99 ms: A 0.10 [0.09, 0.12], B 0.09 [0.08, 0.09]

#### hyperion (A 4 rounds, B 4)

| hold | A mean µs | B mean µs | B / A | disjoint | A top | B top | A holds | B holds |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| loop:sweep | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 1.084 | no | 512 µs | 1024 µs | 41613479 | 42700966 |
| sweep:frames | 1.7 [1.5, 1.8] | 1.3 [1.3, 1.7] | 0.781 | no | 32 µs | 32 µs | 480 | 475 |
| sweep:send | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | - | no | 1 µs | 1 µs | 480 | 475 |
| sweep:judge | 8.0 [7.7, 8.7] | 8.1 [7.8, 8.8] | 1.010 | no | 64 µs | 32 µs | 480 | 475 |
| sweep:delete | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | - | no | 2 µs | 4 µs | 480 | 475 |

| frames handed, over the rounds | A segments | A frames | B segments | B frames |
| --- | --- | --- | --- | --- |
| count:sealed-frames | 0 | 0 | 0 | 0 |
| count:sweep-frames | 0 | 0 | 0 | 0 |
| count:handoff-frames | 0 | 0 | 0 | 0 |

get p99 ms: A 0.22 [0.21, 0.32], B 0.22 [0.19, 0.26]

#### titan (A 4 rounds, B 4)

| hold | A mean µs | B mean µs | B / A | disjoint | A top | B top | A holds | B holds |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| loop:sweep | 0.1 [0.0, 0.1] | 0.0 [0.0, 0.1] | 0.884 | no | 2048 µs | 512 µs | 29645586 | 30900036 |
| sweep:frames | 1.6 [1.4, 1.8] | 1.3 [1.2, 1.5] | 0.808 | no | 32 µs | 32 µs | 475 | 475 |
| sweep:send | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | - | no | 1 µs | 1 µs | 475 | 475 |
| sweep:judge | 7.9 [7.8, 8.2] | 7.9 [7.5, 8.2] | 1.005 | no | 64 µs | 64 µs | 475 | 475 |
| sweep:delete | 0.0 [0.0, 0.0] | 0.1 [0.0, 0.1] | 13.217 | no | 8 µs | 16 µs | 475 | 475 |

| frames handed, over the rounds | A segments | A frames | B segments | B frames |
| --- | --- | --- | --- | --- |
| count:sealed-frames | 0 | 0 | 0 | 0 |
| count:sweep-frames | 0 | 0 | 0 | 0 |
| count:handoff-frames | 0 | 0 | 0 | 0 |

get p99 ms: A 0.22 [0.21, 0.25], B 0.19 [0.19, 0.22]

### rw50/b1/none, each mean the median of a side's rounds with their range

#### europa (A 4 rounds, B 4)

| hold | A mean µs | B mean µs | B / A | disjoint | A top | B top | A holds | B holds |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| message:WalSealed | 4.2 [3.5, 5.7] | 4.2 [3.5, 4.8] | 1.020 | no | 16 µs | 8 µs | 24 | 24 |
| loop:sweep | 0.6 [0.5, 0.6] | 0.5 [0.5, 0.5] | 0.868 | yes | 2048 µs | 128 µs | 3657911 | 3678483 |
| sealed:frames | 0.0 [0.0, 0.2] | 0.8 [0.7, 0.8] | - | yes | 2 µs | 2 µs | 24 | 24 |
| sealed:send | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | - | no | 1 µs | 1 µs | 24 | 24 |
| sweep:frames | 0.1 [0.1, 0.1] | 0.0 [0.0, 0.0] | 0.138 | yes | 2048 µs | 64 µs | 801714 | 798626 |
| sweep:send | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.000 | yes | 4 µs | 1 µs | 801714 | 798626 |
| step:handoff | - | 27.3 [25.5, 28.0] | - | - | - | 128 µs | 0 | 768 |
| sealed:judge | 1.2 [1.0, 1.3] | 0.4 [0.2, 1.0] | 0.357 | no | 4 µs | 4 µs | 24 | 24 |
| sweep:judge | 0.3 [0.3, 0.3] | 0.3 [0.3, 0.3] | 1.019 | no | 128 µs | 128 µs | 801714 | 798626 |
| sealed:delete | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | - | no | 1 µs | 1 µs | 24 | 24 |
| sweep:delete | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 1.421 | no | 32 µs | 16 µs | 801714 | 798626 |

| frames handed, over the rounds | A segments | A frames | B segments | B frames |
| --- | --- | --- | --- | --- |
| count:sealed-frames | 0 | 0 | 0 | 0 |
| count:sweep-frames | 24 | 801945 | 0 | 0 |
| count:handoff-frames | 0 | 0 | 24 | 801914 |

B's steps: 768 over 24 segments, 0 past 128 µs and 0 past 256

get p99 ms: A 0.14 [0.13, 0.14], B 0.14 [0.14, 0.14]

#### hyperion (A 4 rounds, B 4)

| hold | A mean µs | B mean µs | B / A | disjoint | A top | B top | A holds | B holds |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| message:WalSealed | 1919.1 [1111.6, 2281.4] | 68.8 [39.6, 79.8] | 0.036 | yes | 4096 µs | 256 µs | 20 | 20 |
| loop:sweep | 2.7 [2.6, 2.7] | 2.5 [2.4, 2.5] | 0.927 | yes | 4096 µs | 1024 µs | 3578918 | 3542749 |
| sealed:frames | 1857.4 [1071.4, 2218.4] | 51.2 [23.4, 58.2] | 0.028 | yes | 4096 µs | 256 µs | 20 | 20 |
| sealed:send | 4.7 [3.0, 5.6] | 0.0 [0.0, 0.0] | 0.000 | yes | 16 µs | 1 µs | 20 | 20 |
| sweep:frames | 1.3 [1.3, 1.4] | 0.7 [0.7, 0.7] | 0.556 | yes | 4096 µs | 512 µs | 763374 | 762423 |
| sweep:send | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.000 | yes | 16 µs | 1 µs | 763374 | 762423 |
| step:handoff | - | 51.1 [45.3, 52.4] | - | - | - | 512 µs | 0 | 640 |
| sealed:judge | 11.9 [10.6, 13.8] | 7.8 [6.6, 13.2] | 0.655 | no | 32 µs | 64 µs | 20 | 20 |
| sweep:judge | 4.4 [4.3, 4.5] | 4.2 [4.2, 4.4] | 0.973 | no | 256 µs | 1024 µs | 763374 | 762423 |
| sealed:delete | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | - | no | 1 µs | 1 µs | 20 | 20 |
| sweep:delete | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 1.489 | yes | 64 µs | 256 µs | 763374 | 762423 |

| frames handed, over the rounds | A segments | A frames | B segments | B frames |
| --- | --- | --- | --- | --- |
| count:sealed-frames | 13 | 435086 | 0 | 0 |
| count:sweep-frames | 7 | 234262 | 0 | 0 |
| count:handoff-frames | 0 | 0 | 20 | 669418 |

B's steps: 640 over 20 segments, 21 past 128 µs and 4 past 256

get p99 ms: A 0.51 [0.50, 0.53], B 0.48 [0.46, 0.58]

#### titan (A 4 rounds, B 4)

| hold | A mean µs | B mean µs | B / A | disjoint | A top | B top | A holds | B holds |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| message:WalSealed | 2237.8 [2158.6, 2508.4] | 73.5 [64.6, 74.8] | 0.033 | yes | 4096 µs | 256 µs | 20 | 20 |
| loop:sweep | 2.7 [2.7, 2.8] | 2.5 [2.5, 2.5] | 0.915 | yes | 4096 µs | 1024 µs | 3344239 | 3342368 |
| sealed:frames | 2163.4 [2089.0, 2428.4] | 56.2 [49.0, 60.6] | 0.026 | yes | 4096 µs | 128 µs | 20 | 20 |
| sealed:send | 6.9 [5.6, 8.0] | 0.0 [0.0, 0.0] | 0.000 | yes | 32 µs | 1 µs | 20 | 20 |
| sweep:frames | 1.2 [1.2, 1.3] | 0.7 [0.7, 0.7] | 0.546 | yes | 4096 µs | 256 µs | 764362 | 763611 |
| sweep:send | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.000 | no | 16 µs | 1 µs | 764362 | 763611 |
| step:handoff | - | 50.1 [42.9, 56.4] | - | - | - | 512 µs | 0 | 640 |
| sealed:judge | 13.4 [13.0, 17.4] | 6.7 [5.4, 9.2] | 0.500 | yes | 64 µs | 32 µs | 20 | 20 |
| sweep:judge | 4.2 [4.0, 4.4] | 4.0 [3.9, 4.1] | 0.954 | no | 512 µs | 1024 µs | 764362 | 763611 |
| sealed:delete | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | - | no | 1 µs | 1 µs | 20 | 20 |
| sweep:delete | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 1.196 | yes | 128 µs | 64 µs | 764362 | 763611 |

| frames handed, over the rounds | A segments | A frames | B segments | B frames |
| --- | --- | --- | --- | --- |
| count:sealed-frames | 17 | 568920 | 0 | 0 |
| count:sweep-frames | 3 | 100378 | 0 | 0 |
| count:handoff-frames | 0 | 0 | 20 | 669197 |

B's steps: 640 over 20 segments, 12 past 128 µs and 3 past 256

get p99 ms: A 0.48 [0.42, 0.50], B 0.47 [0.45, 0.50]


## The first run, 4,096 entries a step, by arm and member

`target/lab/o200/captures-4096-51713db3`, B at `51713db3`.

### read100/b1/none, each mean the median of a side's rounds with their range

#### europa (A 4 rounds, B 4)

| hold | A mean µs | B mean µs | B / A | disjoint | A top | B top | A holds | B holds |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| loop:sweep | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 1.015 | no | 128 µs | 128 µs | 118545186 | 109338423 |
| sweep:frames | 0.1 [0.1, 0.1] | 0.1 [0.1, 0.2] | 1.032 | no | 4 µs | 4 µs | 576 | 570 |
| sweep:send | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | - | no | 1 µs | 1 µs | 576 | 570 |
| sweep:judge | 3.8 [3.7, 5.8] | 3.8 [3.5, 4.6] | 1.002 | no | 64 µs | 32 µs | 576 | 570 |
| sweep:delete | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | - | no | 1 µs | 2 µs | 576 | 570 |

| frames handed, over the rounds | A segments | A frames | B segments | B frames |
| --- | --- | --- | --- | --- |
| count:sealed-frames | 0 | 0 | 0 | 0 |
| count:sweep-frames | 0 | 0 | 0 | 0 |
| count:handoff-frames | 0 | 0 | 0 | 0 |

get p99 ms: A 0.10 [0.09, 0.11], B 0.11 [0.09, 0.15]

#### hyperion (A 4 rounds, B 4)

| hold | A mean µs | B mean µs | B / A | disjoint | A top | B top | A holds | B holds |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| loop:sweep | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 1.026 | no | 512 µs | 256 µs | 42454253 | 42231958 |
| sweep:frames | 1.7 [1.4, 2.2] | 1.2 [1.1, 1.4] | 0.715 | yes | 16 µs | 16 µs | 470 | 475 |
| sweep:send | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | - | no | 1 µs | 1 µs | 470 | 475 |
| sweep:judge | 7.9 [7.3, 8.7] | 7.6 [7.4, 8.1] | 0.964 | no | 64 µs | 64 µs | 470 | 475 |
| sweep:delete | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.1] | - | no | 2 µs | 16 µs | 470 | 475 |

| frames handed, over the rounds | A segments | A frames | B segments | B frames |
| --- | --- | --- | --- | --- |
| count:sealed-frames | 0 | 0 | 0 | 0 |
| count:sweep-frames | 0 | 0 | 0 | 0 |
| count:handoff-frames | 0 | 0 | 0 | 0 |

get p99 ms: A 0.22 [0.20, 0.26], B 0.25 [0.21, 0.26]

#### titan (A 4 rounds, B 4)

| hold | A mean µs | B mean µs | B / A | disjoint | A top | B top | A holds | B holds |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| loop:sweep | 0.1 [0.0, 0.1] | 0.0 [0.0, 0.0] | 0.879 | no | 1024 µs | 512 µs | 29969276 | 30737182 |
| sweep:frames | 1.6 [1.5, 1.7] | 1.4 [1.3, 1.5] | 0.908 | no | 16 µs | 64 µs | 480 | 480 |
| sweep:send | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | - | no | 1 µs | 1 µs | 480 | 480 |
| sweep:judge | 7.6 [7.4, 8.1] | 7.6 [7.5, 8.4] | 0.999 | no | 32 µs | 32 µs | 480 | 480 |
| sweep:delete | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.1] | - | no | 2 µs | 16 µs | 480 | 480 |

| frames handed, over the rounds | A segments | A frames | B segments | B frames |
| --- | --- | --- | --- | --- |
| count:sealed-frames | 0 | 0 | 0 | 0 |
| count:sweep-frames | 0 | 0 | 0 | 0 |
| count:handoff-frames | 0 | 0 | 0 | 0 |

get p99 ms: A 0.21 [0.19, 0.23], B 0.20 [0.18, 0.21]

### rw50/b1/none, each mean the median of a side's rounds with their range

#### europa (A 4 rounds, B 4)

| hold | A mean µs | B mean µs | B / A | disjoint | A top | B top | A holds | B holds |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| message:WalSealed | 4.2 [3.8, 4.5] | 4.2 [3.7, 4.3] | 1.000 | no | 8 µs | 8 µs | 24 | 24 |
| loop:sweep | 0.6 [0.6, 0.6] | 0.5 [0.5, 0.5] | 0.843 | yes | 4096 µs | 256 µs | 3629370 | 3641986 |
| sealed:frames | 0.2 [0.0, 0.2] | 0.7 [0.5, 0.8] | 4.000 | yes | 2 µs | 2 µs | 24 | 24 |
| sealed:send | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | - | no | 1 µs | 1 µs | 24 | 24 |
| sweep:frames | 0.1 [0.1, 0.1] | 0.0 [0.0, 0.0] | 0.152 | yes | 4096 µs | 256 µs | 793111 | 793801 |
| sweep:send | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.000 | yes | 4 µs | 1 µs | 793111 | 793801 |
| step:handoff | - | 98.3 [89.9, 108.8] | - | - | - | 256 µs | 0 | 192 |
| sealed:judge | 1.2 [1.0, 1.3] | 0.5 [0.5, 0.8] | 0.400 | yes | 4 µs | 2 µs | 24 | 24 |
| sweep:judge | 0.3 [0.3, 0.4] | 0.3 [0.3, 0.3] | 0.893 | no | 256 µs | 128 µs | 793111 | 793801 |
| sealed:delete | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | - | no | 1 µs | 1 µs | 24 | 24 |
| sweep:delete | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 1.964 | yes | 16 µs | 32 µs | 793111 | 793801 |

| frames handed, over the rounds | A segments | A frames | B segments | B frames |
| --- | --- | --- | --- | --- |
| count:sealed-frames | 0 | 0 | 0 | 0 |
| count:sweep-frames | 24 | 801939 | 0 | 0 |
| count:handoff-frames | 0 | 0 | 24 | 801911 |

B's steps: 192 over 24 segments, 45 past 128 µs and 0 past 256

get p99 ms: A 0.13 [0.13, 0.14], B 0.14 [0.13, 0.14]

#### hyperion (A 4 rounds, B 4)

| hold | A mean µs | B mean µs | B / A | disjoint | A top | B top | A holds | B holds |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| message:WalSealed | 1628.9 [1238.0, 2153.2] | 177.3 [74.4, 263.2] | 0.109 | yes | 4096 µs | 1024 µs | 20 | 20 |
| loop:sweep | 2.6 [2.5, 2.6] | 2.4 [2.3, 2.5] | 0.930 | yes | 8192 µs | 1024 µs | 3506732 | 3549944 |
| sealed:frames | 1577.7 [1194.4, 2080.2] | 160.0 [57.8, 243.0] | 0.101 | yes | 4096 µs | 512 µs | 20 | 20 |
| sealed:send | 4.3 [2.8, 5.4] | 0.0 [0.0, 0.0] | 0.000 | yes | 16 µs | 1 µs | 20 | 20 |
| sweep:frames | 1.2 [1.2, 1.3] | 0.7 [0.7, 0.7] | 0.572 | yes | 8192 µs | 1024 µs | 752444 | 758045 |
| sweep:send | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.000 | yes | 16 µs | 1 µs | 752444 | 758045 |
| step:handoff | - | 170.9 [156.3, 185.8] | - | - | - | 512 µs | 0 | 160 |
| sealed:judge | 11.7 [11.2, 13.8] | 7.1 [6.8, 7.2] | 0.607 | yes | 32 µs | 16 µs | 20 | 20 |
| sweep:judge | 4.3 [4.1, 4.3] | 4.2 [4.0, 4.2] | 0.985 | no | 256 µs | 256 µs | 752444 | 758045 |
| sealed:delete | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | - | no | 1 µs | 1 µs | 20 | 20 |
| sweep:delete | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 1.351 | no | 64 µs | 128 µs | 752444 | 758045 |

| frames handed, over the rounds | A segments | A frames | B segments | B frames |
| --- | --- | --- | --- | --- |
| count:sealed-frames | 12 | 401602 | 0 | 0 |
| count:sweep-frames | 8 | 267782 | 0 | 0 |
| count:handoff-frames | 0 | 0 | 20 | 669232 |

B's steps: 160 over 20 segments, 112 past 128 µs and 11 past 256

get p99 ms: A 0.49 [0.46, 0.53], B 0.52 [0.45, 0.53]

#### titan (A 4 rounds, B 4)

| hold | A mean µs | B mean µs | B / A | disjoint | A top | B top | A holds | B holds |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| message:WalSealed | 1509.1 [1175.6, 2344.8] | 129.8 [113.6, 188.2] | 0.086 | yes | 4096 µs | 512 µs | 20 | 20 |
| loop:sweep | 2.7 [2.6, 2.8] | 2.5 [2.4, 2.5] | 0.901 | yes | 4096 µs | 1024 µs | 3343002 | 3290110 |
| sealed:frames | 1462.8 [1133.4, 2277.0] | 113.0 [97.2, 170.8] | 0.077 | yes | 4096 µs | 512 µs | 20 | 20 |
| sealed:send | 3.3 [2.6, 4.8] | 0.0 [0.0, 0.0] | 0.000 | yes | 8 µs | 1 µs | 20 | 20 |
| sweep:frames | 1.3 [1.2, 1.3] | 0.7 [0.7, 0.7] | 0.538 | yes | 4096 µs | 1024 µs | 760455 | 755033 |
| sweep:send | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.000 | yes | 16 µs | 1 µs | 760455 | 755033 |
| step:handoff | - | 178.1 [157.4, 195.9] | - | - | - | 512 µs | 0 | 160 |
| sealed:judge | 12.0 [11.6, 14.4] | 6.8 [6.6, 7.8] | 0.567 | yes | 32 µs | 16 µs | 20 | 20 |
| sweep:judge | 4.2 [4.0, 4.4] | 4.0 [3.9, 4.1] | 0.942 | no | 256 µs | 512 µs | 760455 | 755033 |
| sealed:delete | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | - | no | 1 µs | 1 µs | 20 | 20 |
| sweep:delete | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 1.272 | no | 128 µs | 64 µs | 760455 | 755033 |

| frames handed, over the rounds | A segments | A frames | B segments | B frames |
| --- | --- | --- | --- | --- |
| count:sealed-frames | 11 | 368060 | 0 | 0 |
| count:sweep-frames | 9 | 301171 | 0 | 0 |
| count:handoff-frames | 0 | 0 | 20 | 669310 |

B's steps: 160 over 20 segments, 116 past 128 µs and 19 past 256

get p99 ms: A 0.46 [0.44, 0.48], B 0.44 [0.41, 0.46]

