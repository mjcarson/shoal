# Item 549's fix: the drivers' failure arm, a pace a volume against a pace a drive

<!-- written by exit-drivers.py: python3 -I shoal-spike-scan/results/m40/exit-drivers.py ../shoal-benchmarks/shoal-spike-scan/results/i549-fix/m23, and .../i549-fix/quick for the quick pass -->

Four rounds a side, 2026-12-28 06:51 to 08:06, on the tmdb schema's side cluster (europa, titan, hyperion; the tmdb
nodes held). **before** is the fix's parent, `338166ef`, a pace a volume (every capture's `program_sha256`
`b86abb36…`, its build's); **after** is the fix, `9c3b3718`, a pace a drive (`293ae065…`). `get100` of 1 MiB objects
at 2 and at 16 in flight, titan's `/xfs` pool device failed 34.8 s into each arm and its copies rewritten to titan's
`/xfs2`, a cluster of its own an arm, the tmdb schema's copy with `bulk` left out (item 548), the sides' order reversed
in even rounds, `--event-timeout 400`. F180's figures are each member's over the event's window, from its asking to its
done and four seconds more. *Gets during over before* is each run's own, paired. The predictions are
[i549-fix-predictions.md](i549-fix-predictions.md), its addendum written after the quick pass below. Every node of the
after side logged its volumes by their drive: titan's and hyperion's `/optane` (252:0), `/xfs` (252:1) and `/xfs2`
(252:2) as 259:0.

## What it says

Medians over the four rounds and their ranges:

| Figure | In flight | before | after | Disjoint |
| --- | --- | --- | --- | --- |
| gets during over before | 2 | 0.579 [0.495, 0.585] | 0.575 [0.516, 0.622] | no |
| get p99 during over before | 2 | 3.53 [3.17, 5.76] | 3.94 [2.98, 4.86] | no |
| titan's Bulk gate shut share | 2 | 0.013 [0.012, 0.025] | 0.028 [0.020, 0.042] | no |
| the moves settled after | 2 | 72.1 s [65.1, 75.1] | 78.1 s [66.1, 87.1] | no |
| gets during over before | 16 | 0.855 [0.823, 0.891] | 0.882 [0.851, 0.898] | no |
| get p99 during over before | 16 | 1.96 [1.20, 2.33] | 1.54 [1.17, 1.96] | no |
| titan's Bulk gate shut share | 16 | 0.023 [0.020, 0.058] | 0.046 [0.033, 0.085] | no |
| the moves settled after | 16 | 103 s [91.1, 109] | **117 s [114, 123]** | **yes** |

**The drive's gate buys the gets beside a rebuild nothing measurable here**, and W7 is missed at both 2 and 16 in
flight: after's p99 during is 3.94 and 1.54 times its p99 before, against a budget of 1.10 times. The one disjoint
figure is the moves at 16 in flight, which settled about 14 s later with the drive's gate.

**Why the gate barely shuts on titan.** Titan's drive carries almost none of the gets' reads (at 2 in flight its `/xfs`
took about 1,600 reads and its `/xfs2` 1,800 over an arm; the gets read from europa's and hyperion's copies). Its
Standard I/O, about 130 a second during the failure and 50 before it, is the tables' WAL on `/` (dm-0, written and
never read), much of it the moves' own commits, which run in turn with each move's Bulk writes and so seldom end within
the 5 ms hold before the next one asks. The drive's gate shuts on what is on that drive, and what the gets wait on is
not on titan's.

**The predictions.** Every one of the addendum's held: no difference in the gets, titan's shut share under 0.1 at both
(0.028 and 0.046), the moves within 60 to 130 s, W7 missed at both. Of the first predictions: before's figures held
but its p99 at 16 (1.96 against 1.2 to 1.7); titan's shut share of 0.5 or more after missed, its rule withdrawn by the
addendum with its reason; hyperion's shut share above before's missed at 16 (0.744 against 0.839, overlapping); after's
gets at 2 (0.6 to 0.85, disjoint) and its p99 (1.4 to 2.5, disjoint) missed, as did its p99 at 16 (1.54 against 1.1 to
1.5) and the moves at 100 to 400 s; europa's shut share as before's, after's gets at 16 and W7 missed at 2 held.

## The counted rounds
### after get100/s1m/c16/device_fail

| Figure | r1 | r2 | r3 | r4 | Median [range] |
| --- | --- | --- | --- | --- | --- |
| event done after s | 116.1 | 118.1 | 114.1 | 123.1 | 117 [114, 123] (n 4) |
| outcome | finished | finished | finished | finished | finished, finished, finished, finished |
| gets/s before | 398.6 | 386 | 423 | 454.1 | 411 [386, 454] (n 4) |
| get p99 ms before | 161.2 | 158 | 159.6 | 155.8 | 159 [156, 161] (n 4) |
| gets/s during | 352.7 | 328.4 | 379.9 | 398.8 | 366 [328, 399] (n 4) |
| get p99 ms during | 188.4 | 310.3 | 229.6 | 256.5 | 243 [188, 310] (n 4) |
| gets during over before | 0.8848 | 0.8507 | 0.8983 | 0.8782 | 0.882 [0.851, 0.898] (n 4) |
| get p99 during over before | 1.169 | 1.964 | 1.439 | 1.647 | 1.54 [1.17, 1.96] (n 4) |
| europa Bulk device I/Os | 1.122e+04 | 1.103e+04 | 1.103e+04 | 1.101e+04 | 1.1e+04 [1.1e+04, 1.12e+04] (n 4) |
| europa Bulk gate shut share | 0.9511 | 0.9487 | 0.9586 | 0.9626 | 0.955 [0.949, 0.963] (n 4) |
| europa Standard device I/Os | 3.54e+04 | 3.263e+04 | 3.703e+04 | 4.151e+04 | 3.62e+04 [3.26e+04, 4.15e+04] (n 4) |
| titan Bulk device I/Os | 8332 | 8277 | 8265 | 8216 | 8.27e+03 [8.22e+03, 8.33e+03] (n 4) |
| titan Bulk gate shut share | 0.08453 | 0.05825 | 0.03348 | 0.03264 | 0.0459 [0.0326, 0.0845] (n 4) |
| titan Standard device I/Os | 1.52e+04 | 1.858e+04 | 1.584e+04 | 1.862e+04 | 1.72e+04 [1.52e+04, 1.86e+04] (n 4) |
| hyperion Bulk device I/Os | 3241 | 3382 | 3204 | 3204 | 3.22e+03 [3.2e+03, 3.38e+03] (n 4) |
| hyperion Bulk gate shut share | 0.6087 | 0.5407 | 0.8842 | 0.88 | 0.744 [0.541, 0.884] (n 4) |
| hyperion Standard device I/Os | 1.928e+04 | 1.875e+04 | 1.854e+04 | 1.8e+04 | 1.86e+04 [1.8e+04, 1.93e+04] (n 4) |

### after get100/s1m/c2/device_fail

| Figure | r1 | r2 | r3 | r4 | Median [range] |
| --- | --- | --- | --- | --- | --- |
| event done after s | 73.1 | 66.09 | 83.11 | 87.12 | 78.1 [66.1, 87.1] (n 4) |
| outcome | finished | finished | finished | finished | finished, finished, finished, finished |
| gets/s before | 248.9 | 209.9 | 251.1 | 233.6 | 241 [210, 251] (n 4) |
| get p99 ms before | 21.2 | 21.3 | 21.18 | 21.31 | 21.2 [21.2, 21.3] (n 4) |
| gets/s during | 128.5 | 114.6 | 151.7 | 145.2 | 137 [115, 152] (n 4) |
| get p99 ms during | 103 | 102.5 | 65.02 | 63.55 | 83.8 [63.6, 103] (n 4) |
| gets during over before | 0.5163 | 0.546 | 0.6041 | 0.6218 | 0.575 [0.516, 0.622] (n 4) |
| get p99 during over before | 4.858 | 4.815 | 3.07 | 2.982 | 3.94 [2.98, 4.86] (n 4) |
| europa Bulk device I/Os | 1.099e+04 | 1.093e+04 | 1.095e+04 | 1.112e+04 | 1.1e+04 [1.09e+04, 1.11e+04] (n 4) |
| europa Bulk gate shut share | 0.8533 | 0.8317 | 0.9026 | 0.8864 | 0.87 [0.832, 0.903] (n 4) |
| europa Standard device I/Os | 1.422e+04 | 1.204e+04 | 1.637e+04 | 1.558e+04 | 1.49e+04 [1.2e+04, 1.64e+04] (n 4) |
| titan Bulk device I/Os | 8200 | 8188 | 8118 | 8228 | 8.19e+03 [8.12e+03, 8.23e+03] (n 4) |
| titan Bulk gate shut share | 0.04157 | 0.03526 | 0.0203 | 0.02107 | 0.0282 [0.0203, 0.0416] (n 4) |
| titan Standard device I/Os | 8893 | 8210 | 8506 | 8236 | 8.37e+03 [8.21e+03, 8.89e+03] (n 4) |
| hyperion Bulk device I/Os | 3147 | 3259 | 3195 | 3339 | 3.23e+03 [3.15e+03, 3.34e+03] (n 4) |
| hyperion Bulk gate shut share | 0.6765 | 0.7939 | 0.3191 | 0.5257 | 0.601 [0.319, 0.794] (n 4) |
| hyperion Standard device I/Os | 8234 | 8675 | 8989 | 9571 | 8.83e+03 [8.23e+03, 9.57e+03] (n 4) |

### before get100/s1m/c16/device_fail

| Figure | r1 | r2 | r3 | r4 | Median [range] |
| --- | --- | --- | --- | --- | --- |
| event done after s | 91.1 | 105.1 | 101.1 | 109.1 | 103 [91.1, 109] (n 4) |
| outcome | finished | finished | finished | finished | finished, finished, finished, finished |
| gets/s before | 365.7 | 472.8 | 331.8 | 390.1 | 378 [332, 473] (n 4) |
| get p99 ms before | 162 | 158.1 | 162 | 158.5 | 160 [158, 162] (n 4) |
| gets/s during | 310.1 | 389 | 295.5 | 336.2 | 323 [296, 389] (n 4) |
| get p99 ms during | 378.1 | 331.5 | 194.3 | 287.7 | 310 [194, 378] (n 4) |
| gets during over before | 0.8481 | 0.8229 | 0.8908 | 0.8618 | 0.855 [0.823, 0.891] (n 4) |
| get p99 during over before | 2.333 | 2.097 | 1.199 | 1.816 | 1.96 [1.2, 2.33] (n 4) |
| europa Bulk device I/Os | 1.057e+04 | 1.099e+04 | 1.117e+04 | 1.085e+04 | 1.09e+04 [1.06e+04, 1.12e+04] (n 4) |
| europa Bulk gate shut share | 0.9266 | 0.9633 | 0.9161 | 0.9393 | 0.933 [0.916, 0.963] (n 4) |
| europa Standard device I/Os | 2.729e+04 | 3.82e+04 | 2.565e+04 | 3.13e+04 | 2.93e+04 [2.57e+04, 3.82e+04] (n 4) |
| titan Bulk device I/Os | 8165 | 8132 | 8344 | 8091 | 8.15e+03 [8.09e+03, 8.34e+03] (n 4) |
| titan Bulk gate shut share | 0.05746 | 0.0202 | 0.02178 | 0.02356 | 0.0227 [0.0202, 0.0575] (n 4) |
| titan Standard device I/Os | 1.63e+04 | 1.643e+04 | 1.362e+04 | 1.708e+04 | 1.64e+04 [1.36e+04, 1.71e+04] (n 4) |
| hyperion Bulk device I/Os | 3567 | 3185 | 3337 | 3262 | 3.3e+03 [3.18e+03, 3.57e+03] (n 4) |
| hyperion Bulk gate shut share | 0.9219 | 0.8871 | 0.4242 | 0.79 | 0.839 [0.424, 0.922] (n 4) |
| hyperion Standard device I/Os | 1.418e+04 | 1.604e+04 | 1.793e+04 | 1.771e+04 | 1.69e+04 [1.42e+04, 1.79e+04] (n 4) |

### before get100/s1m/c2/device_fail

| Figure | r1 | r2 | r3 | r4 | Median [range] |
| --- | --- | --- | --- | --- | --- |
| event done after s | 65.08 | 70.1 | 75.1 | 74.1 | 72.1 [65.1, 75.1] (n 4) |
| outcome | finished | finished | finished | finished | finished, finished, finished, finished |
| gets/s before | 232.4 | 223.1 | 247.1 | 249 | 240 [223, 249] (n 4) |
| get p99 ms before | 21.1 | 21.21 | 21.09 | 21.12 | 21.1 [21.1, 21.2] (n 4) |
| gets/s during | 115 | 128.2 | 144.2 | 145.6 | 136 [115, 146] (n 4) |
| get p99 ms during | 121.5 | 81.41 | 66.75 | 67.9 | 74.7 [66.8, 122] (n 4) |
| gets during over before | 0.4949 | 0.5747 | 0.5838 | 0.5846 | 0.579 [0.495, 0.585] (n 4) |
| get p99 during over before | 5.759 | 3.837 | 3.166 | 3.215 | 3.53 [3.17, 5.76] (n 4) |
| europa Bulk device I/Os | 1.102e+04 | 1.098e+04 | 1.102e+04 | 1.092e+04 | 1.1e+04 [1.09e+04, 1.1e+04] (n 4) |
| europa Bulk gate shut share | 0.8095 | 0.8379 | 0.8445 | 0.8527 | 0.841 [0.809, 0.853] (n 4) |
| europa Standard device I/Os | 1.319e+04 | 1.393e+04 | 1.521e+04 | 1.525e+04 | 1.46e+04 [1.32e+04, 1.52e+04] (n 4) |
| titan Bulk device I/Os | 8244 | 8183 | 8242 | 8135 | 8.21e+03 [8.14e+03, 8.24e+03] (n 4) |
| titan Bulk gate shut share | 0.02488 | 0.01359 | 0.0117 | 0.01242 | 0.013 [0.0117, 0.0249] (n 4) |
| titan Standard device I/Os | 9156 | 8536 | 8033 | 8286 | 8.41e+03 [8.03e+03, 9.16e+03] (n 4) |
| hyperion Bulk device I/Os | 3156 | 3170 | 3314 | 3309 | 3.24e+03 [3.16e+03, 3.31e+03] (n 4) |
| hyperion Bulk gate shut share | 0.6765 | 0.5385 | 0.443 | 0.6216 | 0.58 [0.443, 0.676] (n 4) |
| hyperion Standard device I/Os | 9308 | 9632 | 9942 | 9869 | 9.75e+03 [9.31e+03, 9.94e+03] (n 4) |

## The quick pass, a round a side

At `--event-timeout 1200`, 06:29 to 06:46, before the addendum.

### after get100/s1m/c16/device_fail

| Figure | r1 | Median [range] |
| --- | --- | --- |
| event done after s | 92.09 | 92.1 [92.1, 92.1] (n 1) |
| outcome | finished | finished |
| gets/s before | 438.1 | 438 [438, 438] (n 1) |
| get p99 ms before | 155.8 | 156 [156, 156] (n 1) |
| gets/s during | 358.7 | 359 [359, 359] (n 1) |
| get p99 ms during | 323.8 | 324 [324, 324] (n 1) |
| gets during over before | 0.8188 | 0.819 [0.819, 0.819] (n 1) |
| get p99 during over before | 2.079 | 2.08 [2.08, 2.08] (n 1) |
| europa Bulk device I/Os | 1.104e+04 | 1.1e+04 [1.1e+04, 1.1e+04] (n 1) |
| europa Bulk gate shut share | 0.9505 | 0.951 [0.951, 0.951] (n 1) |
| europa Standard device I/Os | 3.032e+04 | 3.03e+04 [3.03e+04, 3.03e+04] (n 1) |
| titan Bulk device I/Os | 8199 | 8.2e+03 [8.2e+03, 8.2e+03] (n 1) |
| titan Bulk gate shut share | 0.05863 | 0.0586 [0.0586, 0.0586] (n 1) |
| titan Standard device I/Os | 1.568e+04 | 1.57e+04 [1.57e+04, 1.57e+04] (n 1) |
| hyperion Bulk device I/Os | 3194 | 3.19e+03 [3.19e+03, 3.19e+03] (n 1) |
| hyperion Bulk gate shut share | 0.68 | 0.68 [0.68, 0.68] (n 1) |
| hyperion Standard device I/Os | 1.593e+04 | 1.59e+04 [1.59e+04, 1.59e+04] (n 1) |

### after get100/s1m/c2/device_fail

| Figure | r1 | Median [range] |
| --- | --- | --- |
| event done after s | 67.09 | 67.1 [67.1, 67.1] (n 1) |
| outcome | finished | finished |
| gets/s before | 227.1 | 227 [227, 227] (n 1) |
| get p99 ms before | 21.15 | 21.2 [21.2, 21.2] (n 1) |
| gets/s during | 123.1 | 123 [123, 123] (n 1) |
| get p99 ms during | 97.6 | 97.6 [97.6, 97.6] (n 1) |
| gets during over before | 0.5419 | 0.542 [0.542, 0.542] (n 1) |
| get p99 during over before | 4.614 | 4.61 [4.61, 4.61] (n 1) |
| europa Bulk device I/Os | 1.095e+04 | 1.1e+04 [1.1e+04, 1.1e+04] (n 1) |
| europa Bulk gate shut share | 0.8478 | 0.848 [0.848, 0.848] (n 1) |
| europa Standard device I/Os | 1.293e+04 | 1.29e+04 [1.29e+04, 1.29e+04] (n 1) |
| titan Bulk device I/Os | 8243 | 8.24e+03 [8.24e+03, 8.24e+03] (n 1) |
| titan Bulk gate shut share | 0.03471 | 0.0347 [0.0347, 0.0347] (n 1) |
| titan Standard device I/Os | 8153 | 8.15e+03 [8.15e+03, 8.15e+03] (n 1) |
| hyperion Bulk device I/Os | 3278 | 3.28e+03 [3.28e+03, 3.28e+03] (n 1) |
| hyperion Bulk gate shut share | 0.7886 | 0.789 [0.789, 0.789] (n 1) |
| hyperion Standard device I/Os | 9116 | 9.12e+03 [9.12e+03, 9.12e+03] (n 1) |

### before get100/s1m/c16/device_fail

| Figure | r1 | Median [range] |
| --- | --- | --- |
| event done after s | 124.1 | 124 [124, 124] (n 1) |
| outcome | finished | finished |
| gets/s before | 453.8 | 454 [454, 454] (n 1) |
| get p99 ms before | 156 | 156 [156, 156] (n 1) |
| gets/s during | 370.2 | 370 [370, 370] (n 1) |
| get p99 ms during | 344.6 | 345 [345, 345] (n 1) |
| gets during over before | 0.8158 | 0.816 [0.816, 0.816] (n 1) |
| get p99 during over before | 2.208 | 2.21 [2.21, 2.21] (n 1) |
| europa Bulk device I/Os | 1.107e+04 | 1.11e+04 [1.11e+04, 1.11e+04] (n 1) |
| europa Bulk gate shut share | 0.9445 | 0.944 [0.944, 0.944] (n 1) |
| europa Standard device I/Os | 4.018e+04 | 4.02e+04 [4.02e+04, 4.02e+04] (n 1) |
| titan Bulk device I/Os | 8251 | 8.25e+03 [8.25e+03, 8.25e+03] (n 1) |
| titan Bulk gate shut share | 0.08692 | 0.0869 [0.0869, 0.0869] (n 1) |
| titan Standard device I/Os | 1.935e+04 | 1.94e+04 [1.94e+04, 1.94e+04] (n 1) |
| hyperion Bulk device I/Os | 3207 | 3.21e+03 [3.21e+03, 3.21e+03] (n 1) |
| hyperion Bulk gate shut share | 0.3462 | 0.346 [0.346, 0.346] (n 1) |
| hyperion Standard device I/Os | 1.854e+04 | 1.85e+04 [1.85e+04, 1.85e+04] (n 1) |

### before get100/s1m/c2/device_fail

| Figure | r1 | Median [range] |
| --- | --- | --- |
| event done after s | 65.08 | 65.1 [65.1, 65.1] (n 1) |
| outcome | finished | finished |
| gets/s before | 202.6 | 203 [203, 203] (n 1) |
| get p99 ms before | 21.33 | 21.3 [21.3, 21.3] (n 1) |
| gets/s during | 110.8 | 111 [111, 111] (n 1) |
| get p99 ms during | 110.1 | 110 [110, 110] (n 1) |
| gets during over before | 0.5468 | 0.547 [0.547, 0.547] (n 1) |
| get p99 during over before | 5.164 | 5.16 [5.16, 5.16] (n 1) |
| europa Bulk device I/Os | 1.095e+04 | 1.09e+04 [1.09e+04, 1.09e+04] (n 1) |
| europa Bulk gate shut share | 0.7977 | 0.798 [0.798, 0.798] (n 1) |
| europa Standard device I/Os | 1.233e+04 | 1.23e+04 [1.23e+04, 1.23e+04] (n 1) |
| titan Bulk device I/Os | 8257 | 8.26e+03 [8.26e+03, 8.26e+03] (n 1) |
| titan Bulk gate shut share | 0.02195 | 0.022 [0.022, 0.022] (n 1) |
| titan Standard device I/Os | 8622 | 8.62e+03 [8.62e+03, 8.62e+03] (n 1) |
| hyperion Bulk device I/Os | 3260 | 3.26e+03 [3.26e+03, 3.26e+03] (n 1) |
| hyperion Bulk gate shut share | 0.7031 | 0.703 [0.703, 0.703] (n 1) |
| hyperion Standard device I/Os | 9942 | 9.94e+03 [9.94e+03, 9.94e+03] (n 1) |
