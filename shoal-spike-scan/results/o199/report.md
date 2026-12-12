# O199: a tick's replication report, before and after, on the lab

[O199](../../../docs/src/appendix/optimizations.md#o199-a-shards-tick-builds-its-whole-replication-report-on-the-loop)'s
before and after (2026-12-12): the cell alone on the `m23` side cluster (`CELL_ONLY=1`), eight side-rounds in the
order A B B A A B B A, each round a cluster bootstrapped fresh, the cell's first 100,000 rows preloaded, and `rw50`
and `read100` each warmed 100 s and measured 120 s. Every member's figures were read each second. Both sides are
`loop-profile` builds of `shoal-spike-scan` for znver1:

- **A**, `e9248cb2`: the tree before O199's fix, its report only timed by its parts, built whole on every tick.
- **B**, `c866ad9d`: the report built in place, sent behind an `Arc`, each group's usage summed again only once its
  table's map changed, and the report built sixteen groups a step on the loop's second inbox.

The hosts were titan and hyperion (Zen1, Ubuntu's 7.0.0-48) and europa (7.0.0-44), with the tmdb nodes and timers
held and the governors at `performance` by `m23-lab.sh`, and every host identical to its snapshot after. Each
member runs five shards of 72 groups on a Zen1 host and six of 60 on europa, ticking twice a second. Each figure is
the median of a side's four rounds' means over the arm's measured window, every shard of a member summed, with the
range of the rounds; "disjoint" says whether the two sides' ranges are. The data is in `../shoal-benchmarks` at
`shoal-spike-scan/results/o199/lab`.

```bash
L=$PWD/target/lab/o199
LAB=$L BUILD=$L/wt-a CELL_ONLY=1 AB_A=$L/wt-a AB_B=$L/wt-b AB_ORDER="A B B A A B B A" \
    OUT=../shoal-benchmarks/shoal-spike-scan/results/o199/lab sh shoal-spike-scan/results/m23-lab.sh start
python3 -I shoal-spike-scan/results/o199-report.py target/lab/o199/captures
python3 -I shoal-spike-scan/results/cell-ab-report.py ../shoal-benchmarks/shoal-spike-scan/results/o199/lab/cell
```

## What it shows

- **The report's hold is a fourteenth of what it was.** In `rw50`, A's report held a Zen1 shard 466 µs (titan) and
  479 µs (hyperion) at the mean in one hold, and europa's 180 µs. B's tick only starts it (under 1.2 µs), and its
  steps hold the loop 31.7 [31.0, 32.1] µs on titan, 31.5 [31.2, 31.7] on hyperion and 11.2 on europa at the mean,
  every one of them in the 128 µs bucket at the p99 or under. The tick itself, `message:Tick`, went from about 505 µs
  to 45 on a Zen1 shard and from 191 to 14 on europa, its p99 from the 1,024 µs bucket to the 128. `read100` is the
  same within a few microseconds.
- **The last step is the longest.** It sums its parts to 61.8 µs on titan and 62.6 on hyperion at the mean, 30 and 31
  of them the loop profile's own figures (`report:profile`), which only this attribution build builds: about 32 µs
  in a product build. A step of groups is about 24 µs (`report:usage` 1.9 and `report:groups` 22).
- **What went:** the deep copy of the report sent and the last one freed on the shard (`report:send`, 74 µs to 6.6
  on a Zen1 shard), the tablet usage, summed again only once a table's map moved (133 µs to 1.9 a step), and the
  comparison of a whole unchanged report (5.5 µs to 0.1). Building every group's report is the same work, 184 to 190
  µs on a Zen1 shard, now 22 µs a step of sixteen.
- **The cell does not move.** Its read p99 and p999 and its rates are within each other's ranges on both arms; only
  `rw50`'s insert p999 is disjoint, 39.8 ms against 38.8, about 2.5%. The tick was under a tenth of a percent of a
  shard's time, so a read's tail behind it was rare: the cell measures nothing either way, as O199 expected.

## The first fix alone

`5f350668` built the report in place and sent it behind an `Arc`, still in one hold. A quick pass of it against A
(`QUICK=1`, one round a side, `target/lab/o199/captures-quick-5f350668`) put a Zen1 shard's `tick:report` at 237 µs
(titan) and 249 (hyperion) in `rw50`, against 419 and 425: the send's copy was gone (54 µs to 8 on titan), but the
usage summed in place was still 72 µs and the groups' reports 104, every one of 72 groups' state and about 10,000
counter lines read cold each tick, which a Zen1 core pays in misses to memory. The user chose to sum a group's usage
only once its table's map changed and to build the report in steps (`c866ad9d`).

| rw50, one round | titan A | titan B | hyperion A | hyperion B | europa A | europa B |
| --- | --- | --- | --- | --- | --- | --- |
| `tick:report` µs | 418.7 | 236.9 | 424.9 | 248.9 | 155.3 | 87.1 |
| `report:usage` µs | 114.3 | 72.1 | 107.6 | 71.4 | 50.5 | 36.4 |
| `report:groups` µs | 186.2 | 104.5 | 187.6 | 103.9 | 60.0 | 30.2 |
| `report:send` µs | 54.0 | 7.7 | 58.8 | 19.8 | 22.6 | 1.9 |

## Every figure, by arm and member

`report hold` is the longer of `tick:report` and `step:report` at the mean, so A's whole report and B's mean step. B's
`report:usage` and `report:groups` are a step's, sixteen groups; its other `report:*` parts are the last step's.

## read100/b1/none, each figure the median of a side's rounds with their range

### europa (A 4 rounds, B 4)

| figure | A | B | B / A | disjoint |
| --- | --- | --- | --- | --- |
| report hold µs | 173.7 [163.8, 185.1] | 13.7 [13.6, 14.1] | 0.079 | yes |
| message:Tick µs | 186.2 [176.4, 197.8] | 16.2 [15.8, 16.3] | 0.087 | yes |
| tick:report µs | 173.7 [163.8, 185.1] | 0.0 [0.0, 0.0] | 0.000 | yes |
| step:report µs | - | 13.7 [13.6, 14.1] | - | - |
| report:usage µs | 51.3 [41.5, 55.7] | 0.6 [0.6, 0.7] | 0.011 | yes |
| report:groups µs | 68.5 [65.5, 69.4] | 8.3 [8.2, 8.5] | 0.121 | yes |
| report:recovery µs | 1.9 [1.9, 2.0] | 1.7 [1.6, 1.9] | 0.900 | yes |
| report:index µs | 2.3 [2.1, 2.4] | 2.3 [2.1, 2.5] | 1.020 | no |
| report:profile µs | 11.5 [11.2, 11.7] | 11.0 [10.8, 11.5] | 0.952 | no |
| report:shard µs | 7.7 [7.5, 8.8] | 4.0 [4.0, 4.1] | 0.527 | yes |
| report:compare µs | 9.5 [8.0, 11.7] | 5.5 [5.3, 6.4] | 0.575 | yes |
| report:send µs | 18.6 [16.6, 19.0] | 1.4 [1.3, 1.5] | 0.073 | yes |
| message:Tick p99 µs's bucket | 512.0 [512.0, 512.0] | 64.0 [64.0, 64.0] | 0.125 | yes |
| tick:report p99 µs's bucket | 512.0 [512.0, 512.0] | 2.0 [2.0, 2.0] | 0.004 | yes |
| step:report p99 µs's bucket | - | 64.0 [64.0, 64.0] | - | - |
| get p99 ms | 0.09 [0.08, 0.12] | 0.10 [0.09, 0.14] | 1.064 | no |

### hyperion (A 4 rounds, B 4)

| figure | A | B | B / A | disjoint |
| --- | --- | --- | --- | --- |
| report hold µs | 417.7 [409.7, 425.5] | 33.6 [32.6, 35.1] | 0.080 | yes |
| message:Tick µs | 454.5 [445.8, 462.9] | 46.6 [45.2, 46.8] | 0.102 | yes |
| tick:report µs | 417.7 [409.7, 425.5] | 1.1 [1.1, 1.2] | 0.003 | yes |
| step:report µs | - | 33.6 [32.6, 35.1] | - | - |
| report:usage µs | 73.3 [72.4, 74.1] | 2.2 [2.2, 2.2] | 0.030 | yes |
| report:groups µs | 195.4 [192.0, 203.4] | 21.6 [20.9, 22.6] | 0.110 | yes |
| report:recovery µs | 5.5 [5.2, 6.0] | 4.4 [4.0, 4.5] | 0.792 | yes |
| report:index µs | 10.9 [10.7, 11.4] | 10.6 [9.9, 11.0] | 0.971 | no |
| report:profile µs | 27.5 [27.0, 28.7] | 24.8 [23.8, 26.2] | 0.903 | yes |
| report:shard µs | 17.5 [16.9, 18.3] | 11.5 [11.5, 11.6] | 0.660 | yes |
| report:compare µs | 21.0 [20.9, 21.9] | 15.8 [14.2, 16.8] | 0.756 | yes |
| report:send µs | 57.5 [55.7, 59.4] | 5.2 [4.8, 5.3] | 0.090 | yes |
| message:Tick p99 µs's bucket | 1024.0 [1024.0, 1024.0] | 256.0 [256.0, 256.0] | 0.250 | yes |
| tick:report p99 µs's bucket | 1024.0 [1024.0, 1024.0] | 12.0 [8.0, 16.0] | 0.012 | yes |
| step:report p99 µs's bucket | - | 128.0 [128.0, 128.0] | - | - |
| get p99 ms | 0.25 [0.22, 0.26] | 0.23 [0.21, 0.31] | 0.944 | no |

### titan (A 4 rounds, B 4)

| figure | A | B | B / A | disjoint |
| --- | --- | --- | --- | --- |
| report hold µs | 409.8 [402.2, 445.7] | 34.0 [32.7, 35.0] | 0.083 | yes |
| message:Tick µs | 445.6 [437.5, 481.9] | 46.0 [45.6, 48.5] | 0.103 | yes |
| tick:report µs | 409.8 [402.2, 445.7] | 1.1 [1.1, 1.2] | 0.003 | yes |
| step:report µs | - | 34.0 [32.7, 35.0] | - | - |
| report:usage µs | 72.1 [70.5, 91.6] | 2.2 [2.0, 2.3] | 0.031 | yes |
| report:groups µs | 193.9 [189.8, 204.6] | 22.0 [21.0, 22.5] | 0.113 | yes |
| report:recovery µs | 5.3 [5.2, 5.4] | 3.9 [3.6, 4.5] | 0.740 | yes |
| report:index µs | 10.6 [10.2, 11.0] | 10.6 [10.1, 10.8] | 0.998 | no |
| report:profile µs | 27.4 [26.6, 28.8] | 25.6 [24.4, 26.1] | 0.934 | yes |
| report:shard µs | 17.5 [17.4, 17.6] | 11.7 [11.0, 11.9] | 0.665 | yes |
| report:compare µs | 20.6 [20.1, 21.4] | 16.1 [13.8, 16.9] | 0.781 | yes |
| report:send µs | 55.4 [54.6, 58.0] | 5.2 [4.8, 5.5] | 0.093 | yes |
| message:Tick p99 µs's bucket | 1024.0 [1024.0, 1024.0] | 256.0 [256.0, 256.0] | 0.250 | yes |
| tick:report p99 µs's bucket | 1024.0 [1024.0, 1024.0] | 12.0 [8.0, 16.0] | 0.012 | yes |
| step:report p99 µs's bucket | - | 128.0 [128.0, 128.0] | - | - |
| get p99 ms | 0.20 [0.18, 0.25] | 0.22 [0.18, 0.25] | 1.064 | no |

## rw50/b1/none, each figure the median of a side's rounds with their range

### europa (A 4 rounds, B 4)

| figure | A | B | B / A | disjoint |
| --- | --- | --- | --- | --- |
| report hold µs | 180.0 [174.6, 188.6] | 11.2 [10.8, 11.3] | 0.062 | yes |
| message:Tick µs | 191.2 [185.4, 200.4] | 13.9 [13.5, 14.4] | 0.072 | yes |
| tick:report µs | 180.0 [174.6, 188.6] | 0.0 [0.0, 0.0] | 0.000 | yes |
| step:report µs | - | 11.2 [10.8, 11.3] | - | - |
| report:usage µs | 71.5 [70.2, 75.6] | 0.4 [0.4, 0.4] | 0.006 | yes |
| report:groups µs | 59.8 [57.2, 61.6] | 6.9 [6.5, 7.0] | 0.115 | yes |
| report:recovery µs | 1.9 [1.8, 2.1] | 1.4 [1.3, 1.6] | 0.779 | yes |
| report:index µs | 3.0 [2.9, 3.3] | 3.3 [3.2, 3.4] | 1.070 | no |
| report:profile µs | 10.7 [10.4, 11.4] | 10.4 [9.9, 10.5] | 0.965 | no |
| report:shard µs | 4.5 [4.3, 4.9] | 3.5 [3.5, 3.5] | 0.773 | yes |
| report:compare µs | 2.5 [1.8, 2.6] | 0.0 [0.0, 0.0] | 0.001 | yes |
| report:send µs | 21.7 [20.4, 22.8] | 1.7 [1.6, 1.8] | 0.080 | yes |
| message:Tick p99 µs's bucket | 512.0 [512.0, 512.0] | 64.0 [64.0, 64.0] | 0.125 | yes |
| tick:report p99 µs's bucket | 512.0 [512.0, 512.0] | 1.0 [1.0, 1.0] | 0.002 | yes |
| step:report p99 µs's bucket | - | 32.0 [32.0, 32.0] | - | - |
| get p99 ms | 0.14 [0.13, 0.14] | 0.14 [0.13, 0.15] | 1.003 | no |

### hyperion (A 4 rounds, B 4)

| figure | A | B | B / A | disjoint |
| --- | --- | --- | --- | --- |
| report hold µs | 479.2 [478.7, 480.2] | 31.5 [31.2, 31.7] | 0.066 | yes |
| message:Tick µs | 515.5 [515.2, 515.9] | 45.0 [43.7, 45.5] | 0.087 | yes |
| tick:report µs | 479.2 [478.7, 480.2] | 0.8 [0.7, 0.9] | 0.002 | yes |
| step:report µs | - | 31.5 [31.2, 31.7] | - | - |
| report:usage µs | 138.1 [137.0, 141.4] | 1.9 [1.9, 1.9] | 0.014 | yes |
| report:groups µs | 190.0 [188.7, 191.6] | 21.2 [21.0, 21.5] | 0.111 | yes |
| report:recovery µs | 5.1 [4.8, 5.3] | 4.2 [4.1, 4.5] | 0.837 | yes |
| report:index µs | 10.5 [10.2, 11.0] | 10.0 [9.9, 10.2] | 0.955 | yes |
| report:profile µs | 30.4 [29.6, 30.7] | 31.0 [31.0, 32.0] | 1.020 | yes |
| report:shard µs | 16.3 [16.2, 16.6] | 10.8 [10.7, 10.9] | 0.666 | yes |
| report:compare µs | 5.7 [5.5, 6.0] | 0.1 [0.1, 0.2] | 0.020 | yes |
| report:send µs | 75.6 [74.7, 76.0] | 6.5 [6.1, 6.8] | 0.086 | yes |
| message:Tick p99 µs's bucket | 1024.0 [1024.0, 1024.0] | 128.0 [128.0, 256.0] | 0.125 | yes |
| tick:report p99 µs's bucket | 1024.0 [1024.0, 1024.0] | 4.0 [4.0, 4.0] | 0.004 | yes |
| step:report p99 µs's bucket | - | 128.0 [128.0, 128.0] | - | - |
| get p99 ms | 0.51 [0.50, 0.52] | 0.49 [0.49, 0.50] | 0.974 | no |

### titan (A 4 rounds, B 4)

| figure | A | B | B / A | disjoint |
| --- | --- | --- | --- | --- |
| report hold µs | 466.2 [447.9, 470.3] | 31.7 [31.0, 32.1] | 0.068 | yes |
| message:Tick µs | 501.9 [482.5, 505.4] | 44.3 [42.9, 44.8] | 0.088 | yes |
| tick:report µs | 466.2 [447.9, 470.3] | 0.8 [0.7, 0.9] | 0.002 | yes |
| step:report µs | - | 31.7 [31.0, 32.1] | - | - |
| report:usage µs | 132.5 [125.1, 137.9] | 1.9 [1.8, 1.9] | 0.014 | yes |
| report:groups µs | 184.0 [178.9, 185.8] | 21.9 [20.7, 22.0] | 0.119 | yes |
| report:recovery µs | 4.8 [4.7, 5.0] | 3.9 [3.5, 4.3] | 0.823 | yes |
| report:index µs | 10.6 [10.2, 11.0] | 10.1 [10.0, 10.3] | 0.953 | no |
| report:profile µs | 29.4 [29.1, 30.1] | 30.2 [29.8, 31.1] | 1.025 | no |
| report:shard µs | 16.2 [15.9, 16.3] | 10.9 [10.8, 11.0] | 0.674 | yes |
| report:compare µs | 5.5 [5.3, 6.1] | 0.1 [0.1, 0.1] | 0.022 | yes |
| report:send µs | 74.2 [71.1, 74.9] | 6.6 [6.3, 6.9] | 0.089 | yes |
| message:Tick p99 µs's bucket | 1024.0 [1024.0, 1024.0] | 128.0 [128.0, 128.0] | 0.125 | yes |
| tick:report p99 µs's bucket | 1024.0 [1024.0, 1024.0] | 4.0 [4.0, 4.0] | 0.004 | yes |
| step:report p99 µs's bucket | - | 128.0 [128.0, 128.0] | - | - |
| get p99 ms | 0.45 [0.43, 0.46] | 0.46 [0.45, 0.52] | 1.024 | no |


## The cell, by side

`cell-ab-report.py` over the same rounds, both sides `loop-profile` builds:

| figure | A median [range] | B median [range] | B/A | disjoint |
| --- | --- | --- | --- | --- |
| read100 read p999_ms | 0.586 [0.543, 0.669] | 0.562 [0.559, 0.674] | 0.959 | no |
| read100 read p99_ms | 0.412 [0.376, 0.460] | 0.408 [0.390, 0.508] | 0.992 | no |
| read100 read per_sec | 207921.092 [179519.500, 210210.242] | 200387.179 [168998.625, 213467.458] | 0.964 | no |
| rw50 insert p999_ms | 39.759 [39.231, 40.191] | 38.767 [38.463, 39.103] | 0.975 | yes |
| rw50 insert p99_ms | 32.159 [30.767, 32.655] | 31.911 [31.295, 32.079] | 0.992 | no |
| rw50 insert per_sec | 1751.500 [1737.142, 2043.550] | 1767.221 [1750.958, 1778.042] | 1.009 | no |
| rw50 read p999_ms | 1.562 [1.500, 1.696] | 1.484 [1.438, 1.548] | 0.950 | no |
| rw50 read p99_ms | 0.823 [0.797, 0.832] | 0.836 [0.806, 0.845] | 1.015 | no |
| rw50 read per_sec | 1753.129 [1738.167, 2046.608] | 1768.742 [1752.433, 1779.150] | 1.009 | no |
