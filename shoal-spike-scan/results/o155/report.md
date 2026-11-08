# O155's attribution: what the run found (2026-11-08)

The run: `BIG_ONLY=1` at `scans.device_reads` 2, 16, 4 and 8, in that order, two rounds each, on A6's build
(`aafc050f`), each setting a LAB of its own, every scan event cut at 420 s (`EVENT_TIMEOUT`) so the cell's
feed of 1,000,000 inserts never wraps inside it. A first pass at two reads ran its scan of `Big` 1,318 s beside
the cell and wrapped the feed; its figures agree with this run's and are not kept. The predictions were written
first ([predictions.md](predictions.md)). Read by:

    python3 -I shoal-spike-scan/results/ab-report.py pace shoal-spike-scan/results/o155/n{2,4,8,16}/m23
    python3 -I shoal-spike-scan/results/ab-report.py big shoal-spike-scan/results/o155/n<n>/m23
    python3 -I shoal-spike-scan/results/m23-i359-report.py target/lab/o155/t420-n{2,4,8,16}/captures

The hosts were identical to their snapshots afterwards (`verify`).

## What held

1. **Held: the share charges each read's whole latency once few overlap.** A 970 EVO's busy time a MiB rose
   3.4 times from sixteen reads to two with the scan alone (5.1 to 17.5 ms) and 11 to 22 times beside the
   cell (13.2 to 13.7 against 152 to 289), and the scan's rate fell with it at every depth: alone, a third;
   beside the cell, a fifth. Four lies between, as predicted; eight reads alone as fast as sixteen (29,350 to
   33,030 partitions a second against 26,280 to 27,990), and beside the cell at 0.56 of it.
2. **The cpu held; its cause did not.** The shards' cores busy over `Big`'s scan alone were 0.62 to 0.81 a
   Zen1 host at every depth, so a partition's cpu rose as the rate fell (556 to 568 ms a 1,000 partitions at
   two against 167 to 179 at sixteen, over the run's whole window). But reads waiting for a place were under
   one a second at two (0.09 to 0.78) and a few at sixteen: the polls of `SLOT_POLL` are not the cpu. The
   takes that waited were the pace's own, a page waiting for its share: about 210 a second at two, 46 ms each,
   and 69 to 100 at sixteen, 77 to 92 ms each, about as many waiting seconds a second at every depth. A take
   behind the head polls once a millisecond, a few thousand wakes a second a host at every depth alike, far
   under the shards' 0.7 cores. The cpu is the node's background, the paced stream's and the scan driver's,
   spread over the partitions the pace lets through, as M23's exit found its gross cost to be.
3. **Held beside the cell at two alone.** The scan's KiB a read stayed at 10.4 to 10.6 alone at every depth
   and beside the cell at four, eight and sixteen; beside the cell at two it fell to 3.8 to 5.7, and 49% to
   70% of its pages ended short, against 0.5% to 1.9% at every other depth.

**The cell gained nothing at two.** Its read p99 over the scan was 3.66 to 3.92 ms at two and 3.64 to 3.73 at
sixteen, a second at a time 3.39 to 3.69 against 3.46 to 3.57; its ratio to before the scan was lower at two
only because those rounds' before windows ran higher (4.05 to 4.21 a second, against 3.18 to 3.72). Its
inserts a second were 1,539 to 1,569 at two and 1,604 to 1,614 at sixteen. At eight its read p99 was lower
than sixteen's in both views (3.35 to 3.45, and 3.16 to 3.23 a second), and at four in one (3.48 to 3.61).

## What was applied

Of the three fixes the user allowed, the run names the third: **a floor on `scans.device_reads`, four**, raised
at a node's start with one warning (`SCAN_DEVICE_READS_FLOOR`, `Scans::settle_device_reads`). Four is the
fewest at which the scan's runs held their size and its pages ended short no more than at sixteen; under it the
scan read a fifth of sixteen's partitions beside the cell and bought the cell nothing. At four and eight a lower
setting still trades a scan's rate for the cell's tail, the operator's to choose.

Not applied:

- **Waiters woken when a read ends, not polled.** Reads waiting for a place were under one a second, and the
  takes' polls a few thousand wakes a second a host whatever the depth: neither holds a scan back nor spends
  the cpu that rose a partition.
- **Waves sized from a floor the cost cannot thin.** Their runs thinned only under the floor. A page ends short
  only between waves, so a wave larger than its device's second would hold a paced page's reads longer, where
  F128 sized it so a page held back hands out what it has soon.

## Every round

| Round | Side | During, s | Scan partitions a second | Read p99 ms, before to during (W7) | During over before (W7) | Read p99 a second, before to during | During over before, a second |
| --- | --- | --- | --- | --- | --- | --- | --- |
| t420-n2 r1 | device_reads: 2 | 425, unfinished | 2571 | 4.00 to 3.66 | 0.914 | 4.21 to 3.39 | 0.806 |
| t420-n2 r2 | device_reads: 2 | 424, unfinished | 2103 | 3.74 to 3.92 | 1.048 | 4.05 to 3.69 | 0.911 |
| t420-n4 r1 | device_reads: 4 | 423, unfinished | 4452 | 3.85 to 3.61 | 0.937 | 3.77 to 3.48 | 0.925 |
| t420-n4 r2 | device_reads: 4 | 424, unfinished | 5140 | 3.23 to 3.48 | 1.078 | 3.13 to 3.25 | 1.038 |
| t420-n8 r1 | device_reads: 8 | 398 | 7519 | 3.38 to 3.35 | 0.991 | 3.13 to 3.16 | 1.011 |
| t420-n8 r2 | device_reads: 8 | 421, unfinished | 6995 | 3.54 to 3.45 | 0.973 | 3.30 to 3.23 | 0.979 |
| t420-n16 r1 | device_reads: 16 | 234 | 12766 | 3.70 to 3.64 | 0.983 | 3.72 to 3.46 | 0.931 |
| t420-n16 r2 | device_reads: 16 | 231 | 12987 | 3.41 to 3.73 | 1.094 | 3.18 to 3.57 | 1.123 |

## The pace, a Zen1 member and an arm a row

| Round | Arm | Member | partitions/s | busy ms a MiB | KiB a read | reads/s | read waits/s | mean read wait ms | take waits/s | mean take wait ms | pages ended short | cost ps a byte |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| n2 r1 | scan/Big/none | titan | 8774 | 17.59 | 10.46 | 417.2 | 0.7841 | 2.202 | 210.4 | 46.12 | 0.01488 | 1.659e+04 |
| n2 r1 | scan/Big/none | hyperion | 8774 | 17.61 | 10.48 | 416.7 | 0.6386 | 0.9446 | 210.2 | 45.6 | 0.01174 | 2.162e+04 |
| n2 r1 | rw50/b1/scan | titan | 2571 | 152.2 | 5.727 | 69.51 | 0.3034 | 1.632 | 35.27 | 220.3 | 0.4928 | 1.348e+05 |
| n2 r1 | rw50/b1/scan | hyperion | 2571 | 289.2 | 3.792 | 56.04 | 0.09251 | 3.947 | 28.61 | 271.6 | 0.6983 | 2.871e+05 |
| n2 r2 | scan/Big/none | titan | 8907 | 17.41 | 10.44 | 422.2 | 0.6639 | 1.679 | 212.7 | 45.83 | 0.01677 | 1.711e+04 |
| n2 r2 | scan/Big/none | hyperion | 8907 | 17.18 | 10.47 | 427 | 0.4236 | 0.6616 | 215.1 | 44.87 | 0.01454 | 1.84e+04 |
| n2 r2 | rw50/b1/scan | titan | 2103 | 185.7 | 5.316 | 61.85 | 0.1369 | 2.318 | 31.54 | 246.8 | 0.556 | 1.984e+05 |
| n2 r2 | rw50/b1/scan | hyperion | 2103 | 280.3 | 4.028 | 54.91 | 0.1776 | 2.503 | 28 | 278 | 0.6822 | 3.195e+05 |
| n4 r1 | scan/Big/none | titan | 1.404e+04 | 10.86 | 10.51 | 682 | 2.504 | 8.14 | 172.5 | 53.61 | 0.005906 | 1.023e+04 |
| n4 r1 | scan/Big/none | hyperion | 1.404e+04 | 10.85 | 10.51 | 673 | 0.1707 | 0.5904 | 170.5 | 47.76 | 0.001999 | 1.104e+04 |
| n4 r1 | rw50/b1/scan | titan | 4452 | 51.97 | 10.49 | 109.4 | 0.04255 | 2.173 | 27.67 | 277.9 | 0.00479 | 2.282e+04 |
| n4 r1 | rw50/b1/scan | hyperion | 4452 | 55.63 | 10.56 | 102 | 0.05366 | 3.457 | 25.91 | 288.9 | 0.007682 | 6.503e+04 |
| n4 r2 | scan/Big/none | titan | 2.235e+04 | 10.79 | 10.48 | 678.7 | 0.1644 | 0.6598 | 171.6 | 50.96 | 0.007237 | 1.037e+04 |
| n4 r2 | scan/Big/none | hyperion | 2.235e+04 | 10.87 | 10.46 | 662.4 | 0.8283 | 2.497 | 166.9 | 50.04 | 0.004736 | 1.18e+04 |
| n4 r2 | rw50/b1/scan | titan | 5140 | 50.3 | 10.56 | 113.1 | 0.0444 | 1.457 | 28.78 | 268.1 | 0.01943 | 6.582e+04 |
| n4 r2 | rw50/b1/scan | hyperion | 5140 | 49.45 | 10.59 | 114.3 | 0.06106 | 3.907 | 29.13 | 261.5 | 0.01139 | 5.111e+04 |
| n8 r1 | scan/Big/none | titan | 2.935e+04 | 6.958 | 10.48 | 1066 | 0 | - | 134.8 | 69.05 | 0 | 6292 |
| n8 r1 | scan/Big/none | hyperion | 2.935e+04 | 6.952 | 10.49 | 888.5 | 6.892 | 1.388 | 111.3 | 64.67 | 0 | 6612 |
| n8 r1 | rw50/b1/scan | titan | 7519 | 23.03 | 10.49 | 239.8 | 0.07978 | 7.092 | 30.33 | 231.3 | 0.01444 | 1.818e+04 |
| n8 r1 | rw50/b1/scan | hyperion | 7519 | 24.67 | 10.5 | 191.1 | 0.1064 | 1.41 | 24.14 | 231.8 | 0.008421 | 2.731e+04 |
| n8 r2 | scan/Big/none | titan | 3.303e+04 | 7.036 | 10.49 | 984.6 | 6.532 | 1.194 | 123.6 | 68.18 | 0 | 6645 |
| n8 r2 | scan/Big/none | hyperion | 3.303e+04 | 6.99 | 10.52 | 1046 | 2.479 | 8.083 | 132.3 | 68.31 | 0 | 6987 |
| n8 r2 | rw50/b1/scan | titan | 6995 | 22.37 | 10.49 | 192.5 | 0.6834 | 1.722 | 24.23 | 214.3 | 0.01354 | 2.28e+04 |
| n8 r2 | rw50/b1/scan | hyperion | 6995 | 28.51 | 10.51 | 199.8 | 0.07057 | 1.924 | 25.29 | 290.2 | 0.007874 | 3.815e+04 |
| n16 r1 | scan/Big/none | titan | 2.799e+04 | 5.083 | 10.46 | 1010 | 4.053 | 1.23 | 68.69 | 76.9 | 0 | 3486 |
| n16 r1 | scan/Big/none | hyperion | 2.799e+04 | 5.182 | 10.48 | 1413 | 0.5375 | 3.691 | 99.22 | 90.03 | 0 | 4721 |
| n16 r1 | rw50/b1/scan | titan | 1.277e+04 | 13.18 | 10.5 | 223.2 | 0.1352 | 2.982 | 15.59 | 217.4 | 0.01388 | 1.32e+04 |
| n16 r1 | rw50/b1/scan | hyperion | 1.277e+04 | 13.49 | 10.49 | 348.8 | 0.09936 | 3.791 | 24.49 | 234.7 | 0.008934 | 1.707e+04 |
| n16 r2 | scan/Big/none | titan | 2.628e+04 | 5.144 | 10.49 | 1423 | 0.6576 | 1.416 | 100.1 | 92.49 | 0 | 4997 |
| n16 r2 | scan/Big/none | hyperion | 2.628e+04 | 5.121 | 10.5 | 984.1 | 7.733 | 3.109 | 66.58 | 75.84 | 0 | 3800 |
| n16 r2 | rw50/b1/scan | titan | 1.299e+04 | 13.3 | 10.48 | 352.3 | 0.1814 | 2.346 | 24.75 | 238.5 | 0.0139 | 1.355e+04 |
| n16 r2 | rw50/b1/scan | hyperion | 1.299e+04 | 13.74 | 10.5 | 217.2 | 0.2428 | 1.239 | 15.1 | 213.6 | 0.01174 | 1.5e+04 |

## Each setting, the median over its rounds and the range

| Figure | device_reads: 16 | device_reads: 2 | device_reads: 4 | device_reads: 8 | Ranges |
| --- | --- | --- | --- | --- | --- |
| The cell's read p99, during over before (client, W7) | 1.04 [0.983, 1.09] | 0.981 [0.914, 1.05] | 1.01 [0.937, 1.08] | 0.982 [0.973, 0.991] | - |
| The cell's read p99 a second, during over before (client) | 1.03 [0.931, 1.12] | 0.858 [0.806, 0.911] | 0.981 [0.925, 1.04] | 0.995 [0.979, 1.01] | - |
| The scan's partitions a second | 1.29e+04 [1.28e+04, 1.3e+04] | 2.34e+03 [2.1e+03, 2.57e+03] | 4.8e+03 [4.45e+03, 5.14e+03] | 7.26e+03 [6.99e+03, 7.52e+03] | - |
| The scan, s | 233 [231, 234] | 424 [424, 425] | 424 [423, 424] | 410 [398, 421] | - |
| europa: get p99, during over before | 1.04 [1.02, 1.07] | 1.07 [1.07, 1.08] | 1.07 [1.05, 1.1] | 1.02 [1.01, 1.04] | - |
| hyperion: get p99, during over before | 0.942 [0.826, 1.06] | 0.788 [0.757, 0.818] | 0.877 [0.857, 0.896] | 0.852 [0.755, 0.949] | - |
| titan: get p99, during over before | 1.05 [0.979, 1.13] | 1.12 [0.927, 1.3] | 1.18 [1.07, 1.3] | 1 [0.997, 1.01] | - |
| europa: get p99 ms during | 0.205 [0.204, 0.206] | 0.198 [0.193, 0.203] | 0.208 [0.207, 0.21] | 0.196 [0.194, 0.198] | - |
| hyperion: get p99 ms during | 3.68 [3.57, 3.78] | 3.83 [3.82, 3.85] | 3.23 [3.03, 3.43] | 3.27 [3.18, 3.37] | - |
| titan: get p99 ms during | 4.45 [4.42, 4.47] | 4.67 [4.31, 5.04] | 4.8 [4.78, 4.83] | 3.91 [3.87, 3.94] | - |
| europa: disk ms a read, during over before | 0.849 [0.847, 0.851] | 0.843 [0.796, 0.89] | 0.742 [0.723, 0.761] | 0.776 [0.772, 0.781] | - |
| hyperion: disk ms a read, during over before | 1.26 [1.03, 1.48] | 1.2 [1.15, 1.24] | 1.35 [1.34, 1.36] | 1.22 [1.18, 1.27] | - |
| titan: disk ms a read, during over before | 1.34 [1.28, 1.4] | 1.09 [0.959, 1.22] | 1.14 [1.08, 1.21] | 1.25 [1.25, 1.25] | - |
| europa: disk ms a read during | 0.0167 [0.0165, 0.0169] | 0.0154 [0.0152, 0.0156] | 0.0154 [0.0154, 0.0154] | 0.0157 [0.0156, 0.0157] | - |
| hyperion: disk ms a read during | 1.24 [1.2, 1.27] | 1.24 [1.21, 1.28] | 1.18 [1.14, 1.23] | 1.2 [1.15, 1.25] | - |
| titan: disk ms a read during | 1.21 [1.17, 1.25] | 1.01 [0.981, 1.04] | 1.12 [1.09, 1.16] | 1.08 [1.07, 1.09] | - |
| europa: disk reads in flight during | 0.000987 [0.000987, 0.000987] | 0.000988 [0.000988, 0.000988] | 0.000987 [0.000987, 0.000987] | 0.000987 [0.000987, 0.000987] | - |
| hyperion: disk reads in flight during | 0.815 [0.766, 0.865] | 0.179 [0.175, 0.183] | 0.261 [0.25, 0.272] | 0.448 [0.437, 0.458] | - |
| titan: disk reads in flight during | 0.862 [0.82, 0.903] | 0.193 [0.188, 0.199] | 0.3 [0.295, 0.305] | 0.488 [0.482, 0.494] | - |
| europa: disk requests in flight during | 0.14 [0.139, 0.14] | 0.137 [0.135, 0.138] | 0.136 [0.135, 0.137] | 0.141 [0.14, 0.141] | - |
| hyperion: disk requests in flight during | 3.79 [3.74, 3.85] | 3.15 [3.14, 3.16] | 3.22 [3.22, 3.23] | 3.42 [3.41, 3.43] | - |
| titan: disk requests in flight during | 3.83 [3.79, 3.87] | 3.17 [3.16, 3.18] | 3.24 [3.24, 3.25] | 3.44 [3.43, 3.46] | - |
| europa: disk ms a flush during | - | - | - | - | - |
| hyperion: disk ms a flush during | 3.14 [3.13, 3.15] | 3.22 [3.18, 3.27] | 3.15 [3.14, 3.15] | 3.14 [3.11, 3.17] | - |
| titan: disk ms a flush during | 3.11 [3.1, 3.11] | 3.12 [3.11, 3.13] | 3.14 [3.13, 3.14] | 3.08 [3.06, 3.1] | - |
| europa: disk MiB read a second during | 0.144 [0.14, 0.147] | 0.103 [0.1, 0.106] | 0.101 [0.1, 0.101] | 0.106 [0.104, 0.108] | - |
| hyperion: disk MiB read a second during | 6.23 [5.75, 6.71] | 0.452 [0.449, 0.456] | 1.78 [1.67, 1.88] | 3.48 [3.29, 3.67] | - |
| titan: disk MiB read a second during | 6.5 [6.23, 6.77] | 0.726 [0.665, 0.787] | 1.99 [1.87, 2.11] | 4.06 [4, 4.13] | - |
| europa: shards' cores busy, during over before | 0.987 [0.974, 1] | 0.993 [0.973, 1.01] | 0.983 [0.974, 0.992] | 1 [0.993, 1.01] | - |
| hyperion: shards' cores busy, during over before | 1.15 [1.1, 1.2] | 1.14 [1.13, 1.15] | 1.13 [1.12, 1.13] | 1.14 [1.12, 1.16] | - |
| titan: shards' cores busy, during over before | 1.16 [1.13, 1.19] | 1.16 [1.15, 1.17] | 1.16 [1.16, 1.16] | 1.14 [1.13, 1.15] | - |
| europa: busiest shard during | 0.133 [0.128, 0.138] | 0.133 [0.128, 0.138] | 0.138 [0.138, 0.138] | 0.138 [0.138, 0.138] | - |
| hyperion: busiest shard during | 0.309 [0.3, 0.318] | 0.299 [0.299, 0.3] | 0.29 [0.289, 0.29] | 0.318 [0.318, 0.318] | - |
| titan: busiest shard during | 0.3 [0.291, 0.31] | 0.304 [0.3, 0.308] | 0.304 [0.299, 0.309] | 0.316 [0.311, 0.321] | - |
| europa: scan bytes on the trickle | 0.00226 [0.0018, 0.00272] | 0.00215 [0.00193, 0.00238] | 0.00154 [0.00152, 0.00156] | 0.00262 [0.00247, 0.00277] | - |
| hyperion: scan bytes on the trickle | 0.0705 [0.0648, 0.0762] | 0.0664 [0.0659, 0.0669] | 0.0538 [0.0524, 0.0552] | 0.0569 [0.054, 0.0598] | - |
| titan: scan bytes on the trickle | 0.0874 [0.0862, 0.0887] | 0.0903 [0.0846, 0.096] | 0.0879 [0.087, 0.0887] | 0.0808 [0.0775, 0.0841] | - |
